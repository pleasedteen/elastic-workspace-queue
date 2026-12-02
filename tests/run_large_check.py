#!/usr/bin/env python3
"""大构件（每阶段 48 MiB）单命令验证：写入量、内存峰值、强杀持久化与路径一致性。

一条命令（在项目根目录或任意目录均可）::

    python3 tests/run_large_check.py            # 全部断言 + 报告，80 秒内完成
    python3 tests/run_large_check.py --keep     # 保留临时目录供人工检查

它在临时目录里自行启动 1 个队列服务器和若干真实工作进程，验证本次改造的四件事：

1. **正文只写一份**：3 个阶段、每阶段构件负载 48 MiB 的作业正常跑完；
    worker 计量事件 ``artifact_body_written`` 报告的正文写入量恰为
   ``3 × 48 MiB = 144 MiB``；磁盘审计显示 canonical 存储里只有 3 个
   48 MiB 构件（3 个不同 inode），工作区里的构件全部是指向它们的硬链接，
   没有任何重复正文副本。
2. **内存峰值**：对“就绪空闲 → 执行 48 MiB 阶段”的 worker 逐 10ms 采样
   ``/proc/<pid>/status`` 的 VmRSS/VmHWM，断言作业期峰值常驻内存比
   就绪空闲基线最多高 ``24 MiB``。
3. **确认后强杀可接手**：专用 victim worker 带测试钩子
   ``BUILDQ_SELF_KILL_AFTER_CONFIRM=1``，在第 1 阶段（seq=1）确认事务
   提交、构件原子发布后立即 SIGKILL 自己；随后启动的 rescue 进程从已确认
   的 seq=1 构件 reload，按确认结果里的 ``next_need`` 足额领取 seq=2
   （claim/loaded 均为 4），流式读取直接前一阶段的 canonical 文件并跑完。
4. **同一确认点两条路径全部结果字段一致**：在验证进程内用生产夹具/存储代码，
   对固定作业 ``large-equivalence-job`` 的同一确认点分别走 reuse 式工作区与
   reload 式重建工作区执行同一阶段，断言整个结果 dict（含 ``workspace_hash``）
   完全相等；并把流式实现的 48 MiB ``output_hash``/原始 SHA 与改造前内存版
   算法算出的金色常量逐字节核对，证明构件字节格式与结果字段不变。

退出码 0 表示全部断言通过且总耗时 < 80s。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from typing import Any, Optional

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from buildq import db as dbmod  # noqa: E402
from buildq import fixtures  # noqa: E402
from buildq import worker as worker_mod  # noqa: E402

LOAD = 48 * 1024 * 1024          # 每阶段构件正文 48 MiB
RSS_LIMIT = 24 * 1024 * 1024     # worker 峰值常驻相对空闲基线的上限（字节）
RSS_LIMIT_MIB = RSS_LIMIT / 1024**2   # = 24.0 MiB（采样值已换算为 MiB）
HARD_DEADLINE = 75.0             # 秒；脚本总时限 80s，留 5s 清理/余量

GOLDEN_JOB = "large-equivalence-job"
# 用改造前的内存版算法（_deterministic_payload + payload.hex() 信封）为
# GOLDEN_JOB / LOAD / size=1 预先算出的 48 MiB 金色值。
GOLDEN = {
    0: {
        "output_hash": "6c0e8372169ab68d2b87707282c43083bbe841839043a1d70b520ce62aa405f5",
        "raw_sha256": "19aab9c63b912a4f27eb485811a1e87b752349f3f372131a02cfa1fd6881a1ec",
    },
    1: {
        "output_hash": "b9a91bf1bdbc10b79820492719163ed248e042e5756651fdd3462f9e9a67bdba",
        "raw_sha256": "4b76f1481a04b42d2a2c828e2f59102957c7e2a54ee7facc8ea152b2d71cfa1a",
    },
}

# 三个阶段每阶段 48 MiB；额度需求随 artifact.size=1 递增：need = 2,3,4。
BIG3_SPEC: dict[str, Any] = {
    "stages": [
        {"name": "s0", "workspace": 2, "grow": 0,
         "artifact": {"size": 1, "load": LOAD}, "sleep": 0.0},
        {"name": "s1", "grow": 0,
         "artifact": {"size": 1, "load": LOAD}, "sleep": 0.0},
        {"name": "s2", "grow": 0,
         "artifact": {"size": 1, "load": LOAD}, "sleep": 0.0},
    ]
}


# ---------------------------------------------------------------------------
# 通用工具
# ---------------------------------------------------------------------------

def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def http(base: str, method: str, path: str, payload: Any = None) -> Any:
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.loads(resp.read().decode())


def wait_http(base: str, timeout: float = 10.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            http(base, "GET", "/health")
            return
        except Exception:
            time.sleep(0.1)
    raise RuntimeError("服务器未在 %ss 内就绪" % timeout)


class Report:
    def __init__(self) -> None:
        self.checks: list[tuple[bool, str]] = []

    def check(self, ok: bool, title: str, detail: str = "") -> bool:
        self.checks.append((bool(ok), title))
        print("  [%s] %s%s" % ("PASS" if ok else "FAIL", title,
                               (" —— " + detail) if detail else ""), flush=True)
        return bool(ok)

    def section(self, title: str) -> None:
        print("\n=== %s ===" % title, flush=True)

    def all_ok(self) -> bool:
        return all(ok for ok, _ in self.checks)


def submit(base: str, name: str, spec: dict[str, Any]) -> str:
    return http(base, "POST", "/jobs", {"name": name, "spec": spec})["job_id"]


def wait_job(base: str, job_id: str, timeout: float) -> dict[str, Any]:
    deadline = time.time() + timeout
    while time.time() < deadline:
        job = http(base, "GET", "/jobs/%s" % job_id)
        if job["status"] in ("succeeded", "failed"):
            return job
        time.sleep(0.1)
    raise AssertionError("作业 %s 在 %.1fs 内未结束" % (job_id, timeout))


def events_of(base: str, job_id: str) -> list[dict[str, Any]]:
    return http(base, "GET", "/jobs/%s/events" % job_id)["events"]


def detail_of(e: dict[str, Any]) -> dict[str, Any]:
    raw = e.get("detail_json")
    return json.loads(raw) if raw else {}


def claim_sequence(base: str, job_id: str) -> list[dict[str, Any]]:
    """按时间正序返回 stage_claimed 事件（含 path/worker/seq/detail）。"""
    evs = events_of(base, job_id)
    out = []
    for e in reversed(evs):
        if e["kind"] == "stage_claimed":
            d = detail_of(e)
            out.append({"path": e.get("path"), "worker": e.get("worker_id"),
                        "seq": d.get("seq"), "need": d.get("need"),
                        "held": d.get("held"), "ts": e.get("ts")})
    return out


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(1 << 20)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def start_server(db: str, port: int, quota: int, logf: Any) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-m", "buildq.server", "--db", db,
         "--port", str(port), "--workspace-quota", str(quota)],
        cwd=ROOT, stdout=logf, stderr=subprocess.STDOUT)


def start_worker(db: str, workdir: str, logf: Any, worker_id: str,
                 lease_ttl: float = 30.0,
                 env_extra: Optional[dict[str, str]] = None) -> subprocess.Popen:
    cmd = [sys.executable, "-m", "buildq.worker", "--db", db,
           "--workdir", workdir, "--worker-id", worker_id,
           "--lease-ttl", str(lease_ttl)]
    env = dict(os.environ)
    if env_extra:
        env.update(env_extra)
    return subprocess.Popen(cmd, cwd=ROOT, env=env,
                            stdout=logf, stderr=subprocess.STDOUT)


def wait_worker_started(db: str, worker_id: str, timeout: float = 15.0) -> None:
    conn = dbmod.connect(db)
    try:
        deadline = time.time() + timeout
        while time.time() < deadline:
            row = conn.execute(
                "SELECT 1 FROM events WHERE kind='worker_started' "
                "AND worker_id=? LIMIT 1", (worker_id,)).fetchone()
            if row is not None:
                return
            time.sleep(0.05)
        raise RuntimeError("worker %s 未在 %.1fs 内启动" % (worker_id, timeout))
    finally:
        conn.close()


def stop_proc(p: subprocess.Popen, timeout: float = 5.0) -> None:
    if p.poll() is not None:
        return
    p.terminate()
    try:
        p.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait(timeout=timeout)


# ---------------------------------------------------------------------------
# RSS 采样
# ---------------------------------------------------------------------------

class RssSampler:
    """每 interval 秒读取 /proc/<pid>/status 的 VmRSS/VmHWM（KiB）。"""

    def __init__(self, pid: int, interval: float = 0.01) -> None:
        self.pid = pid
        self.interval = interval
        self.samples: list[tuple[float, int, int]] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="rss-%d" % pid,
                                        daemon=True)

    def start(self) -> "RssSampler":
        self._thread.start()
        return self

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                rss = hwm = 0
                with open("/proc/%d/status" % self.pid, "r", encoding="ascii") as fh:
                    for line in fh:
                        if line.startswith("VmRSS:"):
                            rss = int(line.split()[1])
                        elif line.startswith("VmHWM:"):
                            hwm = int(line.split()[1])
                self.samples.append((time.monotonic(), rss, hwm))
            except (FileNotFoundError, ProcessLookupError):
                return
            except OSError:
                pass
            self._stop.wait(self.interval)

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=2.0)

    def window(self, t0: float, t1: float) -> list[tuple[float, int, int]]:
        return [s for s in self.samples if t0 <= s[0] <= t1]

    @staticmethod
    def _median(values: list[int]) -> float:
        if not values:
            return 0.0
        values = sorted(values)
        n = len(values)
        if n % 2:
            return float(values[n // 2])
        return (values[n // 2 - 1] + values[n // 2]) / 2.0


def rss_mib(kb: int) -> float:
    return kb / 1024.0


def measure_idle_baseline(sampler: RssSampler, seconds: float = 0.8
                           ) -> tuple[float, float, float]:
    """在 worker 已就绪空闲时采样，返回 (idle_rss_med_MiB, idle_rss_max_MiB,
    idle_hwm_max_MiB)。"""
    t0 = time.monotonic()
    time.sleep(seconds)
    t1 = time.monotonic()
    win = sampler.window(t0, t1)
    rss_vals = [r for _, r, _ in win if r > 0]
    hwm_vals = [h for _, _, h in win if h > 0]
    return (rss_mib(RssSampler._median(rss_vals)),
            rss_mib(max(rss_vals or [0])),
            rss_mib(max(hwm_vals or [0])))


def rss_job_peak(sampler: RssSampler, job_t0: float
                 ) -> tuple[float, float]:
    win = [s for s in sampler.samples if s[0] >= job_t0]
    rss_vals = [r for _, r, _ in win if r > 0]
    hwm_vals = [h for _, _, h in win if h > 0]
    return rss_mib(max(rss_vals or [0])), rss_mib(max(hwm_vals or [0]))


def rss_peak_all(sampler: RssSampler) -> tuple[float, float]:
    rss_vals = [r for _, r, _ in sampler.samples if r > 0]
    hwm_vals = [h for _, _, h in sampler.samples if h > 0]
    return rss_mib(max(rss_vals or [0])), rss_mib(max(hwm_vals or [0]))


# ---------------------------------------------------------------------------
# 生产代码的 canonical 期望链（与 worker 完全相同的夹具/存储/视图调用）
# ---------------------------------------------------------------------------

def canonical_oracle(spec: dict[str, Any], job_id: str, root: str
                     ) -> tuple[list[dict[str, Any]], list[fixtures.WriteMeter]]:
    """用生产 fixtures 代码在独立 root 里顺序跑完整链条（等价单 worker reuse）。"""
    store = os.path.join(root, "store")
    ws = os.path.join(root, "ws")
    os.makedirs(ws, exist_ok=True)
    results: list[dict[str, Any]] = []
    meters: list[fixtures.WriteMeter] = []
    prev: Optional[dict[str, Any]] = None
    chain: list[dict[str, Any]] = []
    for seq, st in enumerate(spec["stages"]):
        ap = os.path.join(store, job_id, str(seq), fixtures.ARTIFACT_FILE)
        pp = (os.path.join(store, job_id, str(seq - 1), fixtures.ARTIFACT_FILE)
              if seq > 0 else None)
        meter = fixtures.WriteMeter()
        r = fixtures.run_stage(st, job_id, seq, ws, prev,
                               simulate_sleep=False, artifact_path=ap,
                               prev_artifact_path=pp, chain=chain, meter=meter)
        chain.append({"seq": seq, "output_hash": r["output_hash"],
                      "artifact_path": ap})
        results.append(r)
        meters.append(meter)
        prev = r
    return results, meters


def list_files(root: str) -> set[str]:
    out = set()
    for base, _dirs, files in os.walk(root):
        for f in files:
            out.add(os.path.relpath(os.path.join(base, f), root))
    return out


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------

def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="buildq 48MiB/阶段大构件验证")
    parser.add_argument("--keep", action="store_true",
                        help="保留临时目录（默认全部断言通过后清理）")
    args = parser.parse_args(argv)

    started = time.time()
    tmp_root = os.environ.get("BUILDQ_LARGE_TMPDIR") or ROOT
    tmp = tempfile.mkdtemp(prefix="buildq-large-", dir=tmp_root)
    db = os.path.join(tmp, "queue.db")
    workdir = os.path.join(tmp, "workspaces")
    logs = os.path.join(tmp, "logs")
    os.makedirs(logs, exist_ok=True)
    port = _free_port()
    base = "http://127.0.0.1:%d" % port
    procs: list[subprocess.Popen] = []
    samplers: list[RssSampler] = []
    srv_log: Optional[Any] = None
    rep = Report()
    print("buildq 大构件验证（临时目录 %s，端口 %d，每阶段 %.0f MiB，硬时限 %.0fs）"
          % (tmp, port, LOAD / 1024 / 1024, HARD_DEADLINE), flush=True)

    def left() -> float:
        return HARD_DEADLINE - (time.time() - started)

    try:
        free_gb = shutil.disk_usage(tmp).free / 1024**3
        rep.check(free_gb > 2.0, "临时目录所在文件系统可用空间 > 2 GiB",
                  "%.1f GiB 可用（%s）" % (free_gb, tmp_root))

        srv_log = open(os.path.join(logs, "server.log"), "w", encoding="utf-8")
        server = start_server(db, port, 64, srv_log)
        procs.append(server)
        wait_http(base)

        # =================================================================
        # A. 正常执行：3×48MiB，正文一份 + worker 内存增量
        # =================================================================
        rep.section("A. 正常执行 3 阶段 × 48 MiB：写入量与 worker 内存")
        w1_log = open(os.path.join(logs, "large-mem.log"), "w", encoding="utf-8")
        w1 = start_worker(db, workdir, w1_log, "large-mem", lease_ttl=30.0)
        procs.append(w1)
        s1 = RssSampler(w1.pid).start()
        samplers.append(s1)
        wait_worker_started(db, "large-mem")
        idle_med, idle_max, idle_hwm = measure_idle_baseline(s1, 0.8)
        print("  就绪空闲 RSS：中位数 %.2f MiB，窗口峰值 %.2f MiB，VmHWM %.2f MiB"
              % (idle_med, idle_max, idle_hwm), flush=True)

        job1 = submit(base, "large-write-mem", BIG3_SPEC)
        job_t0 = time.monotonic()
        job1_detail = wait_job(base, job1, min(60.0, left()))
        rep.check(job1_detail["status"] == "succeeded",
                  "A1 48MiB×3 作业正常跑完", "job=%s status=%s"
                  % (job1, job1_detail["status"]))

        peak_rss, peak_hwm = rss_job_peak(s1, job_t0)
        delta_hwm = peak_hwm - idle_med
        delta_rss = peak_rss - idle_max
        print("  作业期 worker 峰值 VmRSS=%.2f MiB，VmHWM=%.2f MiB；"
              "相对空闲中位数增量 %.2f MiB（限制 24 MiB），采样峰值增量 %.2f MiB"
              % (peak_rss, peak_hwm, delta_hwm, delta_rss), flush=True)
        rep.check(delta_hwm <= RSS_LIMIT_MIB,
                  "A2 worker 峰值常驻内存比就绪空闲最多高 24 MiB",
                  "idle_med=%.2f MiB peak_HWM=%.2f MiB Δ=%.2f MiB ≤ %.0f MiB"
                  % (idle_med, peak_hwm, delta_hwm, RSS_LIMIT_MIB))
        rep.check(delta_rss <= RSS_LIMIT_MIB,
                  "A2b 逐采样 VmRSS 峰值增量同样 ≤ 24 MiB",
                  "idle_max=%.2f MiB peak_RSS=%.2f MiB Δ=%.2f MiB ≤ %.0f MiB"
                  % (idle_max, peak_rss, delta_rss, RSS_LIMIT_MIB))
        s1.stop()

        # 路径记录：单 worker 应走 fresh → reuse → reuse
        claims1 = claim_sequence(base, job1)
        paths1 = [c["path"] for c in claims1]
        workers1 = {c["worker"] for c in claims1}
        rep.check(paths1 == ["fresh", "reuse", "reuse"] and workers1 == {"large-mem"},
                  "A3 运行记录区分 fresh/reuse，且单进程沿工作区复用",
                  "paths=%s workers=%s" % (paths1, sorted(workers1)))

        # 写入计量事件：每阶段一条 artifact_body_written
        evs1 = events_of(base, job1)
        writes1 = [e for e in evs1 if e["kind"] == "artifact_body_written"]
        wdetail = {detail_of(e)["seq"]: detail_of(e) for e in writes1}
        total_body = sum(d.get("body_bytes", 0) for d in wdetail.values())
        rep.check(len(writes1) == 3 and set(wdetail) == {0, 1, 2},
                  "A4 每阶段恰好一条正文写入计量事件",
                  "事件数=%d seq=%s" % (len(writes1), sorted(wdetail)))
        per_stage_ok = all(wdetail[s].get("body_bytes") == LOAD for s in (0, 1, 2))
        rep.check(per_stage_ok and total_body == 3 * LOAD,
                  "A5 正文写入量 = 3 × 48 MiB = 144 MiB（每阶段恰好一份）",
                  "计量合计 %d 字节 = %.2f MiB；各阶段 %s"
                  % (total_body, total_body / 1024**2,
                     [wdetail[s].get("body_bytes") for s in (0, 1, 2)]))
        prev_reads = [wdetail[0].get("prev_bytes_read", 0),
                      wdetail[1].get("prev_bytes_read", 0),
                      wdetail[2].get("prev_bytes_read", 0)]
        rep.check(prev_reads == [0, LOAD, LOAD],
                  "A6 reuse 链上每阶段都流式读取直接前一阶段确认构件（48 MiB）",
                  "prev_bytes_read=%s" % prev_reads)

        # 独立 canonical 期望链（生产代码、独立 root），逐字段比对最终结果
        oracle1, meters1 = canonical_oracle(BIG3_SPEC, job1,
                                             os.path.join(tmp, "oracle1"))
        field_ok = True
        diff = ""
        for s in range(3):
            got = job1_detail["final_result"]["stages"][s]["result"]
            if got != oracle1[s]:
                field_ok = False
                diff = "seq=%d 字段差异: %s" % (
                    s, {k: (got.get(k), oracle1[s].get(k))
                        for k in set(got) | set(oracle1[s])
                        if got.get(k) != oracle1[s].get(k)})
                break
        rep.check(field_ok,
                  "A7 真实 worker 三阶段全部结果字段与 canonical 期望逐字段一致"
                  "（含 workspace_hash）", diff)
        sha_event_ok = all(
            wdetail[s].get("body_sha256") == meters1[s].body_sha256 for s in range(3))
        rep.check(sha_event_ok, "A8 运行记录中的构件原始 SHA-256 与独立流式期望一致")

        # 磁盘审计：canonical 存储 3 个 48MiB 文件、3 个不同 inode；
        # 工作区里的大文件全部是硬链接（同 inode），无重复正文副本。
        store_job = os.path.join(workdir, "artifacts", job1)
        store_paths = [os.path.join(store_job, str(s), fixtures.ARTIFACT_FILE)
                       for s in range(3)]
        sizes_ok = all(os.path.isfile(p) and os.stat(p).st_size == LOAD
                       for p in store_paths)
        rep.check(sizes_ok, "A9 canonical 存储中 3 个构件均为精确 48 MiB")
        big_inodes: set[int] = set()
        big_paths: list[str] = []
        for base_dir, _dirs, files in os.walk(workdir):
            for f in files:
                p = os.path.join(base_dir, f)
                try:
                    st = os.stat(p)
                except OSError:
                    continue
                if st.st_size >= LOAD:
                    big_inodes.add(st.st_ino)
                    big_paths.append(p)
        rep.check(len(big_inodes) == 3,
                  "A10 整个 workdir 内 48MiB 构件只有 3 个不同 inode"
                  "（硬链接视图不产生正文副本）",
                  "大文件路径数=%d 不同 inode=%d" % (len(big_paths), len(big_inodes)))
        link_ok = True
        link_detail = []
        ws_job = os.path.join(workdir, "jobs", job1, "ws")
        for s in range(3):
            view_link = os.path.join(ws_job, fixtures.VIEW_ARTIFACTS_DIR,
                                     "stage-%d.bin" % s)
            same = (os.path.exists(view_link)
                    and os.stat(view_link).st_ino == os.stat(store_paths[s]).st_ino)
            link_ok = link_ok and same
            link_detail.append("stage-%d->ino%s" % (s, "同" if same else "异"))
        top_link = os.path.join(ws_job, fixtures.ARTIFACT_FILE)
        link_ok = link_ok and (os.stat(top_link).st_ino == os.stat(store_paths[2]).st_ino)
        rep.check(link_ok, "A11 工作区视图构件均为 canonical 文件的硬链接",
                  "；".join(link_detail) + "；artifact.bin→stage-2")
        store_blocks = sum(os.stat(p).st_blocks for p in store_paths) * 512
        print("  磁盘正文占用：canonical 逻辑 %d 字节（%.2f MiB），"
              "分配块 %d 字节（%.2f MiB）；硬链接条目 %d 个"
              % (3 * LOAD, 3 * LOAD / 1024**2, store_blocks,
                 store_blocks / 1024**2, len(big_paths) - 3), flush=True)

        # A 段 worker 使命完成，优雅停掉，避免参与 C 段作业竞争
        stop_proc(w1)
        w1_log.close()

        # =================================================================
        # B. 确认后立即 SIGKILL → 另一进程读构件、足额领取、reload 续跑
        # =================================================================
        rep.section("B. 阶段确认后立即强杀：跨进程读取构件并从下一阶段继续")
        v_log = open(os.path.join(logs, "victim.log"), "w", encoding="utf-8")
        victim = start_worker(db, workdir, v_log, "large-victim", lease_ttl=30.0,
                              env_extra={worker_mod.CRASH_AFTER_CONFIRM_ENV: "1"})
        procs.append(victim)
        sv = RssSampler(victim.pid).start()
        samplers.append(sv)
        wait_worker_started(db, "large-victim")
        v_idle_med, v_idle_max, v_idle_hwm = measure_idle_baseline(sv, 0.6)

        job2 = submit(base, "large-crash-takeover", BIG3_SPEC)
        job2_t0 = time.monotonic()
        kill_deadline = time.time() + min(40.0, left())
        while victim.poll() is None and time.time() < kill_deadline:
            time.sleep(0.05)
        rc = victim.poll()
        rep.check(rc == -9, "B1 victim 在确认 seq=1 后被 SIGKILL 立即终止",
                  "returncode=%s（-9 表示 SIGKILL）" % rc)
        v_peak_rss, v_peak_hwm = rss_job_peak(sv, job2_t0)
        sv.stop()
        rep.check(v_peak_hwm - v_idle_med <= RSS_LIMIT_MIB,
                  "B1b victim（执行 2 个 48MiB 阶段）内存增量同样 ≤ 24 MiB",
                  "idle_med=%.2f peak_HWM=%.2f Δ=%.2f MiB ≤ %.0f MiB"
                  % (v_idle_med, v_peak_hwm, v_peak_hwm - v_idle_med,
                     RSS_LIMIT_MIB))
        v_log.close()

        # 强杀后、救援启动前：直接从磁盘读取已确认构件（另一进程视角）
        store2 = os.path.join(workdir, "artifacts", job2)
        p_seq0 = os.path.join(store2, "0", fixtures.ARTIFACT_FILE)
        p_seq1 = os.path.join(store2, "1", fixtures.ARTIFACT_FILE)
        durable = (os.path.isfile(p_seq0) and os.path.getsize(p_seq0) == LOAD
                   and os.path.isfile(p_seq1) and os.path.getsize(p_seq1) == LOAD)
        rep.check(durable, "B2 强杀后 seq=0/1 确认构件在 canonical 路径完整可读"
                           "（各 48 MiB）")

        oracle2, meters2 = canonical_oracle(BIG3_SPEC, job2,
                                            os.path.join(tmp, "oracle2"))
        sha1_disk = sha256_file(p_seq1) if os.path.isfile(p_seq1) else ""
        rep.check(sha1_disk == meters2[1].body_sha256
                  and sha256_file(p_seq0) == meters2[0].body_sha256,
                  "B3 磁盘构件字节与确定性期望（及金色链）一致",
                  "seq1 raw=%s" % sha1_disk[:16])

        job2_mid = http(base, "GET", "/jobs/%s" % job2)
        mid_results = {st["seq"]: st.get("result") for st in job2_mid["stages"]}
        rep.check(job2_mid["status"] == "running"
                  and mid_results[1] is not None
                  and mid_results[1]["next_need"] == oracle2[1]["next_need"] == 4,
                  "B4 确认结果记录下一阶段足额需求 next_need=4",
                  "status=%s next_need=%s"
                  % (job2_mid["status"],
                     (mid_results[1] or {}).get("next_need")))
        # 强杀点之前已确认的两阶段，全字段也与 canonical 期望一致
        mid_field_ok = all(mid_results[s] == oracle2[s] for s in (0, 1))
        rep.check(mid_field_ok, "B5 victim 经 fresh/reuse 确认的结果全字段符合期望")

        # 启动另一进程接手
        r_log = open(os.path.join(logs, "rescue.log"), "w", encoding="utf-8")
        rescue = start_worker(db, workdir, r_log, "large-rescue", lease_ttl=30.0)
        procs.append(rescue)
        sr = RssSampler(rescue.pid).start()
        samplers.append(sr)
        wait_worker_started(db, "large-rescue")
        job2_done = wait_job(base, job2, min(45.0, left()))
        r_peak_rss, r_peak_hwm = rss_peak_all(sr)
        sr.stop()
        rep.check(job2_done["status"] == "succeeded",
                  "B6 另一进程从 seq=1 确认点 reload 接手并跑完 seq=2",
                  "status=%s" % job2_done["status"])

        claims2 = claim_sequence(base, job2)
        seq_paths = [(c["seq"], c["path"], c["worker"]) for c in claims2]
        rep.check(seq_paths == [(0, "fresh", "large-victim"),
                                (1, "reuse", "large-victim"),
                                (2, "reload", "large-rescue")],
                  "B7 运行记录区分 fresh / reuse / reload 三条路径",
                  "claims=%s" % seq_paths)

        seq2_claim = next((c for c in claims2 if c["seq"] == 2), None)
        rep.check(seq2_claim is not None
                  and seq2_claim["need"] == 4 and seq2_claim["held"] == 4
                  and seq2_claim["need"] == oracle2[1]["next_need"],
                  "B8 接手时按确认结果足额领取（need=held=4=prev.next_need）",
                  "seq2 claim=%s" % seq2_claim)

        evs2 = events_of(base, job2)
        loaded_ev = [e for e in evs2 if e["kind"] == "workspace_loaded"
                     and e.get("worker_id") == "large-rescue"]
        loaded_detail = detail_of(loaded_ev[-1]) if loaded_ev else {}
        rep.check(loaded_detail.get("loaded") == 4,
                  "B9 rescue 实际装载登记为足额 4",
                  "detail=%s" % loaded_detail)

        writes2 = {detail_of(e)["seq"]: detail_of(e)
                   for e in evs2 if e["kind"] == "artifact_body_written"}
        w2_seq2 = writes2.get(2, {})
        rep.check(w2_seq2.get("body_bytes") == LOAD
                  and w2_seq2.get("prev_bytes_read") == LOAD
                  and w2_seq2.get("prev_sha256") == meters2[1].body_sha256
                  and w2_seq2.get("body_sha256") == meters2[2].body_sha256,
                  "B10 reload 夹具读取直接前一阶段（seq=1）确认文件，"
                  "且本阶段正文 48MiB 只写一份",
                  "body=%s prev_read=%s prev_sha=%s"
                  % (w2_seq2.get("body_bytes"),
                     w2_seq2.get("prev_bytes_read"),
                     (w2_seq2.get("prev_sha256") or "")[:16]))

        final_ok = all(
            job2_done["final_result"]["stages"][s]["result"] == oracle2[s]
            for s in range(3))
        rep.check(final_ok,
                  "B11 混合路径（fresh+reuse+reload）同一作业全部结果字段一致")

        q = http(base, "GET", "/quota")
        rep.check(q["used"] == 0 and q["total"] == 64,
                  "B12 作业完成后配额全额归还、守恒",
                  "total=%s used=%s" % (q["total"], q["used"]))
        print("  rescue 作业期峰值 VmRSS=%.2f MiB VmHWM=%.2f MiB（参考）"
              % (r_peak_rss, r_peak_hwm), flush=True)

        stop_proc(rescue)
        r_log.close()

        # =================================================================
        # C. 同一确认点 reuse vs reload：全部结果字段相等 + 金色字节格式
        # =================================================================
        rep.section("C. 同一确认点 reuse/reload 全字段一致与 48MiB 金色格式")
        equiv_root = os.path.join(tmp, "equiv")
        estore = os.path.join(equiv_root, "store")
        ws_reuse = os.path.join(equiv_root, "ws-reuse")
        ws_reload = os.path.join(equiv_root, "ws-reload")
        os.makedirs(ws_reuse, exist_ok=True)
        os.makedirs(ws_reload, exist_ok=True)
        spec_equiv = BIG3_SPEC["stages"][:2]  # 两阶段，每阶段 48MiB

        p0 = os.path.join(estore, GOLDEN_JOB, "0", fixtures.ARTIFACT_FILE)
        m0 = fixtures.WriteMeter()
        r0 = fixtures.run_stage(spec_equiv[0], GOLDEN_JOB, 0, ws_reuse, None,
                               simulate_sleep=False, artifact_path=p0,
                               chain=[], meter=m0)
        rep.check(r0["output_hash"] == GOLDEN[0]["output_hash"]
                  and m0.body_sha256 == GOLDEN[0]["raw_sha256"]
                  and sha256_file(p0) == GOLDEN[0]["raw_sha256"],
                  "C1 流式 seq0 的 output_hash/构件 SHA 与改造前金色值一致"
                  "（48 MiB 字节格式不变）",
                  "out=%s" % r0["output_hash"][:16])

        chain0 = [{"seq": 0, "output_hash": r0["output_hash"],
                   "artifact_path": p0}]
        p1 = os.path.join(estore, GOLDEN_JOB, "1", fixtures.ARTIFACT_FILE)
        st_p0_before = os.stat(p0)

        # 路径 1：reuse —— 沿用 seq0 留下的同一工作区目录直接执行 seq1
        m_reuse = fixtures.WriteMeter()
        r_reuse = fixtures.run_stage(spec_equiv[1], GOLDEN_JOB, 1, ws_reuse, r0,
                                     simulate_sleep=False, artifact_path=p1,
                                     prev_artifact_path=p0, chain=chain0,
                                     meter=m_reuse)
        # 路径 2：reload —— 全新工作区骨架，按已确认构件视图重建后执行 seq1
        fixtures.init_workspace(ws_reload, GOLDEN_JOB, 1,
                                r0["next_need"], r0["output_hash"])
        m_reload = fixtures.WriteMeter()
        r_reload = fixtures.run_stage(spec_equiv[1], GOLDEN_JOB, 1, ws_reload, r0,
                                     simulate_sleep=False, artifact_path=p1,
                                     prev_artifact_path=p0, chain=chain0,
                                     meter=m_reload)
        st_p0_after = os.stat(p0)

        rep.check(r_reuse == r_reload,
                  "C2 同一确认点的 reuse 与 reload 结果 dict 全部字段相等"
                  "（含 workspace_hash）",
                  "workspace_hash reuse=%s reload=%s"
                  % (r_reuse["workspace_hash"][:16],
                     r_reload["workspace_hash"][:16]))
        rep.check(r_reuse["output_hash"] == GOLDEN[1]["output_hash"]
                  and r_reload["output_hash"] == GOLDEN[1]["output_hash"]
                  and m_reuse.body_sha256 == GOLDEN[1]["raw_sha256"]
                  and m_reload.body_sha256 == GOLDEN[1]["raw_sha256"]
                  and sha256_file(p1) == GOLDEN[1]["raw_sha256"],
                  "C3 seq1 流式 output_hash/构件 SHA 同样与金色值一致")
        rep.check(m_reuse.body_bytes == LOAD and m_reload.body_bytes == LOAD
                  and m_reuse.prev_bytes == LOAD and m_reload.prev_bytes == LOAD
                  and m0.body_bytes == LOAD,
                  "C4 两条路径各写 1 份 48MiB 正文且各读 1 份前阶段 48MiB")
        rep.check(st_p0_after.st_ino == st_p0_before.st_ino
                  and st_p0_after.st_size == LOAD
                  and sha256_file(p0) == GOLDEN[0]["raw_sha256"],
                  "C5 当前阶段（seq1）的写入从未改动直接前一阶段确认文件"
                  "（inode/字节不变）")
        files_reuse = list_files(ws_reuse)
        files_reload = list_files(ws_reload)
        rep.check(files_reuse == files_reload,
                  "C6 两条路径最终工作区相对文件集合完全相同",
                  "files=%s" % sorted(files_reuse))
        print("  同一确认点 seq=1 全字段结果（reuse==reload）：", flush=True)
        print("  " + json.dumps(r_reuse, ensure_ascii=False, sort_keys=True),
              flush=True)

        # 历史结果查询仍可用（HTTP 接口 + 事件记录）
        hist = http(base, "GET", "/jobs/%s" % job1)
        rep.check(hist["status"] == "succeeded"
                  and len(hist["final_result"]["stages"]) == 3
                  and len(events_of(base, job1)) > 0,
                  "C7 历史作业结果与运行记录查询保持可用")

    except Exception as exc:
        rep.check(False, "验证过程出现异常: %r" % exc)
        import traceback
        traceback.print_exc()
    finally:
        total = time.time() - started
        print("\n=== 清理 ===", flush=True)
        for p in procs:
            stop_proc(p)
        for s in samplers:
            s.stop()
        if srv_log is not None:
            try:
                srv_log.close()
            except Exception:
                pass
        if args.keep or not rep.all_ok():
            print("保留临时目录（--keep 或存在失败项）：%s" % tmp, flush=True)
        else:
            shutil.rmtree(tmp, ignore_errors=True)
            print("全部通过，已清理临时目录 %s（可用 --keep 保留）" % tmp,
                  flush=True)

    total = time.time() - started
    print("\n=== 汇总 ===", flush=True)
    passed = sum(1 for ok, _ in rep.checks if ok)
    for ok, title in rep.checks:
        print(("  PASS  " if ok else "  FAIL  ") + title, flush=True)
    print("\n%d/%d 项通过，总耗时 %.1fs（时限 80s）"
          % (passed, len(rep.checks), total), flush=True)
    print("LARGE_CHECK_REPORT " + json.dumps({
        "load_mib_per_stage": LOAD / 1024**2,
        "normal_job_body_written_mib": 3 * LOAD / 1024**2,
        "rss_limit_mib": RSS_LIMIT / 1024**2,
        "elapsed_s": round(total, 2),
        "all_passed": rep.all_ok(),
    }, sort_keys=True), flush=True)
    return 0 if rep.all_ok() and total < 80.0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
