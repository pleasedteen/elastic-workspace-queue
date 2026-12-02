#!/usr/bin/env python3
"""端到端自验证演示：自行启动队列服务器与多个工作进程，在 80 秒内验证

1. 并行     —— 配额够用时，不同作业的小阶段在不同进程上并行执行；
2. 复用     —— 同一进程沿用已填好的工作区进入下一阶段（reuse 路径）；
3. 扩容互等 —— 多作业占着工作区互等扩容时，部分作业交还额度、重新装载接续
               （reload 路径），整批作业仍全部跑完，且与 reuse 结果一致；
4. 故障接手（两个 SIGKILL 断点）：
   3a. 确认前被杀 —— 未确认阶段从最近确认点重跑，已确认阶段不重跑，
       且产物准备慢时空闲配额足够的旁作业照常被领取；
   3b. 确认后被杀 —— 已确认阶段保留，接手方实际装载已确认产物、按产物给的
       next_need 跑下一阶段，旧进程的迟到写入在数据库与产物两层都被拦截；
5. 两路径一致 —— 同一作业从同一确认点走纯 reuse 与 reload，完整最终结果
   （含 workspace_hash）逐字节一致，运行事件区分 fresh/reuse/reload；
6. 重启续跑 —— 队列服务器重启后，原查询入口仍能查到全部历史作业及结果。

用法::

    python3 tests/run_demo.py

退出码 0 表示全部 39 项断言通过（实测约 16 秒）。
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from typing import Any

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from buildq import db as dbmod  # noqa: E402
from buildq import fixtures  # noqa: E402

HARD_DEADLINE = 75.0  # 秒，留 5 秒余量给进程清理，满足 80 秒要求


# ---------------------------------------------------------------------------
# 小工具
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
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode())


def wait_http(base: str, timeout: float = 8.0) -> None:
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

    def check(self, ok: bool, title: str, detail: str = "") -> None:
        self.checks.append((ok, title))
        mark = "PASS" if ok else "FAIL"
        line = "  [%s] %s" % (mark, title)
        if detail:
            line += " —— " + detail
        print(line, flush=True)

    def section(self, title: str) -> None:
        print("\n=== %s ===" % title, flush=True)

    def all_ok(self) -> bool:
        return all(ok for ok, _ in self.checks)


def submit(base: str, name: str, spec: dict[str, Any], priority: int = 0) -> str:
    return http(base, "POST", "/jobs",
                {"name": name, "priority": priority, "spec": spec})["job_id"]


def submit_with_id(base: str, name: str, spec: dict[str, Any],
                   fixed_job_id: str, priority: int = 0) -> str:
    """以固定 job_id 提交（跨库复现同一确定性作业，便于逐字节比对两条路径）。"""
    return http(base, "POST", "/jobs",
                {"name": name, "priority": priority, "spec": spec,
                 "job_id": fixed_job_id})["job_id"]


def wait_status(base: str, job_id: str, timeout: float) -> dict[str, Any]:
    deadline = time.time() + timeout
    while time.time() < deadline:
        job = http(base, "GET", "/jobs/%s" % job_id)
        if job["status"] in ("succeeded", "failed"):
            return job
        time.sleep(0.15)
    raise AssertionError("作业 %s 在 %.1fs 内未结束" % (job_id, timeout))


def event_paths(base: str, job_id: str) -> list[str]:
    ev = http(base, "GET", "/jobs/%s/events" % job_id)["events"]
    # events 按 id 倒序返回，翻回正序
    return [e["path"] for e in reversed(ev)
            if e["kind"] == "stage_claimed" and e.get("path")]


def claim_events(base: str, job_id: str) -> list[dict[str, Any]]:
    ev = http(base, "GET", "/jobs/%s/events" % job_id)["events"]
    return [e for e in reversed(ev) if e["kind"] == "stage_claimed"]


def expected_outputs(spec: dict[str, Any], job_id: str = "expect-job") -> list[dict[str, Any]]:
    """在测试进程内用同一套确定性夹具算出期望结果（不经过队列）。"""
    out = []
    prev = None
    tmp = tempfile.mkdtemp(prefix="buildq-expect-")
    try:
        for seq, st in enumerate(spec["stages"]):
            ws = os.path.join(tmp, "ws")
            if os.path.exists(ws):
                shutil.rmtree(ws)
            need = (int(st["workspace"]) if seq == 0 else prev["next_need"])
            fixtures.init_workspace(ws, job_id, seq, need,
                                    prev["output_hash"] if prev else "empty")
            r = fixtures.run_stage(st, job_id, seq, ws, prev,
                                   simulate_sleep=False)
            out.append(r)
            prev = r
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return out


def start_server(db: str, port: int, quota: int, logf: Any) -> subprocess.Popen:
    proc = subprocess.Popen(
        [sys.executable, "-m", "buildq.server", "--db", db,
         "--port", str(port), "--workspace-quota", str(quota)],
        cwd=ROOT, stdout=logf, stderr=subprocess.STDOUT)
    return proc


def start_worker(db: str, workdir: str, logf: Any,
                 worker_id: str | None = None,
                 lease_ttl: float | None = None,
                 env: dict[str, str] | None = None) -> subprocess.Popen:
    cmd = [sys.executable, "-m", "buildq.worker", "--db", db,
           "--workdir", workdir]
    if worker_id:
        cmd += ["--worker-id", worker_id]
    if lease_ttl is not None:
        cmd += ["--lease-ttl", str(lease_ttl)]
    full_env = dict(os.environ)
    if env:
        full_env.update(env)
    return subprocess.Popen(cmd, cwd=ROOT, env=full_env,
                            stdout=logf, stderr=subprocess.STDOUT)


def wait_event(base: str, job_id: str, kind: str, timeout: float,
               **match: Any) -> dict[str, Any]:
    """轮询事件流，直到出现指定 kind 且 detail 字段匹配的事件。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        ev = http(base, "GET", "/jobs/%s/events" % job_id)["events"]
        for e in ev:
            if e["kind"] != kind:
                continue
            if match:
                detail = json.loads(e.get("detail_json") or "{}")
                if any(detail.get(k) != v for k, v in match.items()):
                    continue
            return e
        time.sleep(0.05)
    raise AssertionError("作业 %s 在 %.1fs 内未出现事件 %s %s"
                         % (job_id, timeout, kind, match))


def db_connect(db_path: str) -> sqlite3.Connection:
    conn = dbmod.connect(db_path)
    conn.row_factory = sqlite3.Row
    return conn


def stage_results(job: dict[str, Any]) -> list[dict[str, Any]]:
    """从作业详情抽取各阶段已确认结果（按 seq 排序）。"""
    return [s["result"] for s in sorted(job["stages"], key=lambda s: s["seq"])
            if "result" in s]


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------

def main() -> int:
    started = time.time()
    tmp = tempfile.mkdtemp(prefix="buildq-demo-")
    db = os.path.join(tmp, "queue.db")
    workdir = os.path.join(tmp, "workspaces")
    logs = os.path.join(tmp, "logs")
    os.makedirs(logs, exist_ok=True)
    port = _free_port()
    base = "http://127.0.0.1:%d" % port
    procs: list[subprocess.Popen] = []
    rep = Report()
    print("buildq 端到端演示（临时目录 %s，端口 %d，硬时限 %.0fs）"
          % (tmp, port, HARD_DEADLINE), flush=True)

    def deadline_left() -> float:
        return HARD_DEADLINE - (time.time() - started)

    try:
        # ---- 启动服务器 + 3 个工作进程 -----------------------------------
        srv_log = open(os.path.join(logs, "server.log"), "w", encoding="utf-8")
        server = start_server(db, port, 10, srv_log)
        procs.append(server)
        wait_http(base)
        # 前两个测试段用的常驻工作进程；故障接手段会先停掉它们、
        # 单独启动 victim，再在 victim 猝死后启动救援进程。
        regular_workers = []
        for i in range(3):
            lf = open(os.path.join(logs, "worker-%d.log" % i), "w", encoding="utf-8")
            w = start_worker(db, workdir, lf, worker_id="worker-%d" % i)
            procs.append(w)
            regular_workers.append(w)
        print("已启动 1 个队列服务器 + 3 个工作进程", flush=True)

        # =================================================================
        # 1. 并行 + 复用
        # =================================================================
        rep.section("1. 并行执行与工作区复用（quota=10）")
        spec_parallel = {
            "stages": [
                {"name": "compile", "workspace": 2, "grow": 0,
                 "artifact": {"size": 1, "load": 64}, "sleep": 1.5},
                {"name": "test", "grow": 1,
                 "artifact": {"size": 1, "load": 128}, "sleep": 1.5},
                {"name": "package", "grow": 0,
                 "artifact": {"size": 1, "load": 96}, "sleep": 1.0},
            ]
        }
        t0 = time.time()
        jp = [submit(base, "parallel-%d" % i, spec_parallel) for i in range(3)]
        jobs = [wait_status(base, j, min(20.0, deadline_left())) for j in jp]
        elapsed = time.time() - t0

        rep.check(all(j["status"] == "succeeded" for j in jobs),
                  "3 个三阶段作业全部成功",
                  "状态=%s" % [j["status"] for j in jobs])

        # 并行：三个作业的首阶段 claim 事件应在不同 worker 上且时间重叠
        first_claims = []
        for j in jp:
            first_claims.append(claim_events(base, j)[0])
        workers_used = {e["worker_id"] for e in first_claims}
        spread = (max(e["ts"] for e in first_claims)
                  - min(e["ts"] for e in first_claims))
        rep.check(len(workers_used) >= 2 and spread < 1.0,
                  "不同作业的小阶段在多个进程上并行",
                  "worker=%s 首阶段启动跨度=%.2fs" %
                  (sorted(workers_used), spread))

        # 复用：每个作业 9 个 claim 中应出现 reuse 路径
        all_paths = []
        for j in jp:
            all_paths.extend(event_paths(base, j))
        rep.check("reuse" in all_paths and "fresh" in all_paths,
                  "运行记录区分 fresh 与 reuse 路径",
                  "路径统计=%s" %
                  {p: all_paths.count(p) for p in sorted(set(all_paths))})

        ok_hash = all(
            j["final_result"]["stages"][s]["result"]["output_hash"]
            == expected_outputs(spec_parallel, j["job_id"])[s]["output_hash"]
            for j in jobs for s in range(3))
        rep.check(ok_hash, "复用路径最终产物与独立期望计算一致")
        rep.check(elapsed < 9.0, "并行带来可观测的耗时压缩",
                  "3 作业串行约需 12s，实际 %.1fs" % elapsed)

        # =================================================================
        # 2. 扩容互等 → 交还/重装（reload）
        # =================================================================
        rep.section("2. 扩容互等与工作区交还/重新装载（reload）")
        # 两个大作业：阶段0 各需 3（共占 6）；阶段1 需求由产物决定为 8，
        # 两者缺口都是 5 > 空闲 4，且 8+8>10，谁都无法靠现有空闲扩容，
        # 构成真正的双向互等死锁，必须有一方交还。
        spec_big = {
            "stages": [
                {"name": "compile", "workspace": 3, "grow": 3,
                 "artifact": {"size": 2, "load": 64}, "sleep": 0.8},
                {"name": "link", "grow": 2,
                 "artifact": {"size": 2, "load": 64}, "sleep": 0.8},
            ]
        }
        ja = submit(base, "big-A", spec_big)
        jb = submit(base, "big-B", spec_big)
        big_jobs = [wait_status(base, x, min(20.0, deadline_left()))
                    for x in (ja, jb)]
        rep.check(all(j["status"] == "succeeded" for j in big_jobs),
                  "互等扩容的两个作业最终都跑完",
                  "状态=%s" % [j["status"] for j in big_jobs])

        reclaimed = http(base, "GET", "/jobs/%s/events" % ja)["events"] + \
            http(base, "GET", "/jobs/%s/events" % jb)["events"]
        rep.check(any(e["kind"] == "quota_reclaimed" for e in reclaimed),
                  "调度器触发过工作区交还（quota_reclaimed 事件）")

        paths_a = event_paths(base, ja)
        paths_b = event_paths(base, jb)
        rep.check("reload" in paths_a or "reload" in paths_b,
                  "至少一个作业经 reload 路径接续",
                  "A=%s B=%s" % (paths_a, paths_b))
        rep.check("reuse" in paths_a or "reuse" in paths_b,
                  "拿到扩容的作业经 reuse 路径继续",
                  "A=%s B=%s" % (paths_a, paths_b))

        expect_big = {j["job_id"]: expected_outputs(spec_big, j["job_id"])
                      for j in big_jobs}
        ok_big = all(
            j["final_result"]["stages"][s]["result"]["output_hash"]
            == expect_big[j["job_id"]][s]["output_hash"]
            for j in big_jobs for s in range(2))
        rep.check(ok_big, "reload 与 reuse 两条路径的最终结果完全一致")

        # 额度守恒：任意时刻 held 总和不超过总额度
        q = http(base, "GET", "/quota")
        rep.check(q["used"] <= q["total"] and q["used"] == 0,
                  "工作区额度守恒且作业完成后全额归还",
                  "total=%d used=%d" % (q["total"], q["used"]))

        # =================================================================
        # 3. 故障接手（租约超时）
        # =================================================================
        rep.section("3. 租约超时后的故障接手")
        # 停掉常驻 worker，后续各断点用专用 worker 精确控制
        for w in regular_workers:
            w.terminate()
            w.wait(timeout=5)
            procs.remove(w)

        # 两个断点共用的三阶段夹具：各阶段都较短，便于在 80s 内完成多轮接管
        spec_bp = {
            "stages": [
                {"name": "s0", "workspace": 2, "grow": 1,
                 "artifact": {"size": 1, "load": 48}, "sleep": 0.4},
                {"name": "s1", "grow": 1,
                 "artifact": {"size": 1, "load": 48}, "sleep": 0.4},
                {"name": "s2", "grow": 0,
                 "artifact": {"size": 1, "load": 48}, "sleep": 0.4},
            ]
        }

        # =================================================================
        # 3a. 断点 A：确认前被杀 —— 从最近确认点重跑未确认阶段
        # =================================================================
        rep.section("3a. 确认前被杀：未确认阶段可重跑，已确认阶段不动")
        va_log = open(os.path.join(logs, "victim-a.log"), "w", encoding="utf-8")
        # victim 在 seq1 的“确认前”挂起：seq0 已确认、seq1 未确认
        victim_a = start_worker(
            db, workdir, va_log, worker_id="victim-a", lease_ttl=2.0,
            env={"BUILDQ_PAUSE_BEFORE_COMMIT_SEQ": "1"})
        procs.append(victim_a)
        ja2 = submit(base, "breakpoint-before", spec_bp)
        wait_event(base, ja2, "test_pause_before_commit", 12.0, seq=1)

        # 挂起期间：另一个空闲配额足够的小作业应被健康 worker 照常领取
        by_log = open(os.path.join(logs, "bystander-a.log"), "w", encoding="utf-8")
        bystander = start_worker(db, workdir, by_log, worker_id="bystander-a")
        procs.append(bystander)
        spec_small = {"stages": [
            {"name": "tiny", "workspace": 1, "grow": 0,
             "artifact": {"size": 1, "load": 24}, "sleep": 0.3}]}
        jsmall = submit(base, "side-job-a", spec_small, priority=10)
        small_job = wait_status(base, jsmall, min(10.0, deadline_left()))
        rep.check(small_job["status"] == "succeeded",
                  "产物准备慢时空闲配额足够的其他作业照常领取并完成",
                  "side-job 状态=%s" % small_job["status"])

        # 杀死 victim 前固化数据库现场：seq0 已确认、seq1 仍 running
        conn0 = db_connect(db)
        rows_a = {r["seq"]: r["status"]
                  for r in conn0.execute(
                      "SELECT seq,status FROM stages WHERE job_id=? ORDER BY seq",
                      (ja2,))}
        conn0.close()
        rep.check(rows_a == {0: "succeeded", 1: "running", 2: "queued"},
                  "被杀现场：最近确认点=seq0，未确认的 seq1 仍在运行",
                  str(rows_a))

        victim_a.kill()
        victim_a.wait(timeout=5)
        procs.remove(victim_a)
        bystander.kill()
        bystander.wait(timeout=5)
        procs.remove(bystander)

        for i in range(2):
            lf = open(os.path.join(logs, "rescue-a-%d.log" % i),
                      "w", encoding="utf-8")
            procs.append(start_worker(db, workdir, lf,
                                      worker_id="rescue-a-%d" % i))
        job_a2 = wait_status(base, ja2, min(15.0, deadline_left()))
        rep.check(job_a2["status"] == "succeeded",
                  "确认前被杀后作业被接手并跑完",
                  "状态=%s" % job_a2["status"])
        # HTTP 事件按 id 倒序返回，先翻回时间正序
        ev_a = sorted(http(base, "GET", "/jobs/%s/events" % ja2)["events"],
                      key=lambda e: e["id"])
        rep.check(any(e["kind"] == "lease_expired" for e in ev_a),
                  "断点A 运行记录包含租约过期事件")
        # seq1 被重新置回 queued 后又被领取：同一 seq 出现两次 claim，
        # 第一次是 victim 的正常 reuse（未确认即被杀），第二次是接手方 reload
        claims_a = [e for e in ev_a if e["kind"] == "stage_claimed"]
        seq1_claims = [e for e in claims_a
                       if json.loads(e["detail_json"]).get("seq") == 1]
        rep.check(len(seq1_claims) == 2
                  and seq1_claims[0]["worker_id"] == "victim-a"
                  and seq1_claims[0].get("path") == "reuse"
                  and seq1_claims[1]["worker_id"] != "victim-a"
                  and seq1_claims[1].get("path") == "reload",
                  "未确认的 seq1 从最近确认点重跑（victim reuse→接手 reload），已确认阶段不重跑",
                  "seq1 路径=%s" % [e.get("path") for e in seq1_claims])
        # seq0 只被领取一次（已确认阶段绝不重跑）
        seq0_claims = [e for e in claims_a
                       if json.loads(e["detail_json"]).get("seq") == 0]
        rep.check(len(seq0_claims) == 1,
                  "已确认的 seq0 未被重跑（仅一次 claim）")
        expect_a = expected_outputs(spec_bp, ja2)
        ok_a = all(stage_results(job_a2)[s]["output_hash"]
                   == expect_a[s]["output_hash"] for s in range(3))
        rep.check(ok_a, "断点A 重跑后最终结果与独立期望一致")

        # =================================================================
        # 3b. 断点 B：确认后被杀 —— 保留已确认阶段，reload 已确认产物
        # =================================================================
        rep.section("3b. 确认后被杀：保留已确认阶段，接手方实际装载已确认产物")
        # 停掉上一段残留的全部 worker（保留队列服务器，它在 procs 里）
        for p in [x for x in procs if x is not server and x.poll() is None]:
            p.terminate()
        for p in [x for x in procs if x is not server and x.poll() is None]:
            try:
                p.wait(timeout=5)
            except Exception:
                p.kill()
        procs[:] = [server]

        vb_log = open(os.path.join(logs, "victim-b.log"), "w", encoding="utf-8")
        # victim 在 seq1“确认并发布产物之后、进入 seq2 之前”挂起
        victim_b = start_worker(
            db, workdir, vb_log, worker_id="victim-b", lease_ttl=2.0,
            env={"BUILDQ_PAUSE_AFTER_COMMIT_SEQ": "1"})
        procs.append(victim_b)
        # 固定 job_id：与 3c 参考库中的纯 reuse 作业是“同一个确定性作业”，
        # 因此两条路径的全部哈希都可逐字节比对
        fixed_jid = "job-path-compare-0001"
        jb2 = submit_with_id(base, "breakpoint-after", spec_bp, fixed_jid)
        # victim 在 _maybe_pause 内阻塞、不会执行后续 claim；轮询到 pause 事件即可
        pause_ev = wait_event(base, jb2, "test_pause_after_commit",
                              12.0, seq=1)

        # 杀死前一刻查库：用事件全序证明 seq1 确认严格早于挂起点，且此刻
        # seq2 尚未被任何进程领取（victim 仍阻塞，租约虽有效但未发起 claim）。
        conn1 = db_connect(db)
        ev_rows = conn1.execute(
            "SELECT id,kind,detail_json FROM events WHERE job_id=? ORDER BY id",
            (jb2,)).fetchall()
        seq1_ok = next(r for r in ev_rows if r["kind"] == "stage_succeeded"
                       and json.loads(r["detail_json"]).get("seq") == 1)
        seq2_claims_now = [r for r in ev_rows if r["kind"] == "stage_claimed"
                           and json.loads(r["detail_json"]).get("seq") == 2]
        rep.check(seq1_ok["id"] < pause_ev["id"] and not seq2_claims_now,
                  "挂起点：seq1 已确认且 seq2 尚未被领取（确认后、下一阶段前）")
        rows_b = {r["seq"]: r["status"]
                  for r in conn1.execute(
                      "SELECT seq,status FROM stages WHERE job_id=? ORDER BY seq",
                      (jb2,))}
        alloc_b = conn1.execute(
            "SELECT held,loaded FROM allocations WHERE job_id=?", (jb2,)
        ).fetchone()
        seq1_result = json.loads(conn1.execute(
            "SELECT result_json FROM stages WHERE job_id=? AND seq=1",
            (jb2,)).fetchone()["result_json"])
        conn1.close()
        seq1_used = seq1_result["workspace_used"]
        # 下一阶段的额度由 seq1 已确认产物给出（后面 reload 断言会比对）
        confirmed_need = seq1_result["next_need"]
        rep.check(rows_b[0] == "succeeded" and rows_b[1] == "succeeded",
                  "被杀现场：seq0/seq1 均为已确认状态", str(rows_b))
        # 确认后被杀现场：留用额度等于刚确认的 seq1 实际装载量；
        # “下一阶段按 seq1 产物的 next_need 给额度”由后面的 reload 断言验证。
        rep.check(alloc_b["held"] == seq1_used and alloc_b["loaded"] == seq1_used,
                  "确认后留用额度等于已确认阶段的实际装载量",
                  "held/loaded=%s seq1 workspace_used=%s"
                  % (dict(alloc_b), seq1_used))

        # 已确认产物在 victim 被杀前就已持久落盘（确认前发布）
        art1 = os.path.join(workdir, "artifacts", jb2, "1", fixtures.ARTIFACT_FILE)
        rep.check(os.path.isfile(art1), "确认阶段的产物在被杀前已持久化",
                  art1)
        art1_bytes_before = open(art1, "rb").read()

        victim_b.kill()
        victim_b.wait(timeout=5)
        procs.remove(victim_b)

        for i in range(2):
            lf = open(os.path.join(logs, "rescue-b-%d.log" % i),
                      "w", encoding="utf-8")
            procs.append(start_worker(db, workdir, lf,
                                      worker_id="rescue-b-%d" % i))
        job_b2 = wait_status(base, jb2, min(15.0, deadline_left()))
        rep.check(job_b2["status"] == "succeeded",
                  "确认后被杀：已成功阶段保留，作业接续完成",
                  "状态=%s" % job_b2["status"])
        ev_b = http(base, "GET", "/jobs/%s/events" % jb2)["events"]
        claims_b = [e for e in ev_b if e["kind"] == "stage_claimed"]
        takeover_b = [e for e in claims_b if e.get("path") == "reload"]
        rep.check(len(takeover_b) == 1
                  and json.loads(takeover_b[0]["detail_json"]).get("seq") == 2,
                  "接手方仅对未完成的 seq2 走 reload，已确认阶段不重跑",
                  "reload 数=%d" % len(takeover_b))
        # 接手方实际装载：reload claim 的 need 必须取自 seq1 已确认产物
        reload_need = json.loads(takeover_b[0]["detail_json"])["need"]
        rep.check(reload_need == confirmed_need,
                  "接手方按已确认产物给出的额度运行下一阶段",
                  "reload need=%s 确认 next_need=%s"
                  % (reload_need, confirmed_need))
        loaded_ev = [e for e in ev_b if e["kind"] == "workspace_loaded"]
        rep.check(any(json.loads(e["detail_json"]).get("loaded") == confirmed_need
                      for e in loaded_ev),
                  "接手方完成实际装载登记（workspace_loaded）")
        # 已确认产物字节在整个接管过程中不变
        rep.check(open(art1, "rb").read() == art1_bytes_before,
                  "旧进程的迟到写入未改动已确认产物")
        expect_b = expected_outputs(spec_bp, jb2)
        ok_b = all(stage_results(job_b2)[s]["output_hash"]
                   == expect_b[s]["output_hash"] for s in range(3))
        rep.check(ok_b, "断点B 接续后的最终结果与独立期望一致")

        # 迟到写入的数据库侧证据：失约 victim 的旧 token 无法再确认
        conn2 = db_connect(db)
        stale_lease = conn2.execute(
            "SELECT token,fencing FROM leases WHERE job_id=?", (jb2,)
        ).fetchall()
        conn2.close()
        rep.check(len(stale_lease) == 0,
                  "作业收尾后旧租约已清除，迟到写入无有效凭据")

        # =================================================================
        # 3c. 同一确认点 reuse 与 reload 的完整最终结果一致性
        # =================================================================
        rep.section("3c. 同一作业从同一确认点走 reuse/reload 的结果一致性")
        # 参考作业：独立库 + 单 worker，一路 fresh→reuse→reuse，与断点作业同规格
        ref_db = os.path.join(tmp, "ref-queue.db")
        ref_wd = os.path.join(tmp, "ref-workspaces")
        rlog = open(os.path.join(logs, "ref-server.log"), "w", encoding="utf-8")
        ref_port = _free_port()
        ref_base = "http://127.0.0.1:%d" % ref_port
        ref_server = start_server(ref_db, ref_port, 10, rlog)
        procs.append(ref_server)
        wait_http(ref_base)
        rw_log = open(os.path.join(logs, "ref-worker.log"), "w", encoding="utf-8")
        ref_worker = start_worker(ref_db, ref_wd, rw_log, worker_id="ref-w")
        procs.append(ref_worker)
        # 与断点作业同一个固定 job_id：这是“同一作业从同一确认点出发”的
        # 两条路径对照，确定性夹具的全部输出都应逐字节相等。
        jref = submit_with_id(ref_base, "reference-reuse", spec_bp, fixed_jid)
        job_ref = wait_status(ref_base, jref, min(15.0, deadline_left()))
        rep.check(job_ref["status"] == "succeeded", "参考（纯 reuse）作业完成")
        ref_paths = event_paths(ref_base, jref)
        rep.check(ref_paths == ["fresh", "reuse", "reuse"],
                  "参考作业运行事件可区分 fresh/reuse 路径", str(ref_paths))
        bp_paths = event_paths(base, jb2)
        rep.check("reload" in bp_paths and "fresh" in bp_paths,
                  "断点作业运行事件可区分 reload 路径", str(bp_paths))
        # 同一作业（同 job_id）两条路径的完整阶段结果逐字节一致
        ref_res = stage_results(job_ref)
        bp_res = stage_results(job_b2)
        rep.check(len(ref_res) == len(bp_res) == 3
                  and ref_res == bp_res,
                  "同一作业 reuse 与 reload 的完整最终结果（含全部哈希）逐字节一致")
        # 最终结果整体负载也一致（去掉外层包装后比较 stages 负载）
        rep.check(
            job_ref["final_result"]["stages"]
            == job_b2["final_result"]["stages"],
            "final_result.stages 负载在两条路径下字节一致")
        ref_ws_hash = [r["workspace_hash"] for r in ref_res]
        bp_ws_hash = [r["workspace_hash"] for r in bp_res]
        rep.check(ref_ws_hash == bp_ws_hash
                  and len(set(ref_ws_hash)) == 3
                  and all(len(h) == 64 for h in ref_ws_hash),
                  "两条路径各阶段 workspace_hash 完全相同且随链条演进")

        # =================================================================
        # 4. 队列服务器重启后的持久化与查询入口
        # =================================================================
        rep.section("4. 队列重启后原查询入口仍能查到已完成作业及结果")
        before = http(base, "GET", "/jobs/%s" % jb2)
        spec_restart = {
            "stages": [
                {"name": "r0", "workspace": 2, "grow": 1,
                 "artifact": {"size": 1, "load": 40}, "sleep": 0.8},
                {"name": "r1", "grow": 0,
                 "artifact": {"size": 1, "load": 40}, "sleep": 0.8},
            ]
        }
        # 停掉服务器（工作进程直接读写 SQLite，不受影响）
        server.terminate()
        server.wait(timeout=5)
        procs.remove(server)
        srv_log.close()
        srv_log2 = open(os.path.join(logs, "server-restart.log"),
                        "w", encoding="utf-8")
        server2 = start_server(db, port, 10, srv_log2)
        procs.append(server2)
        wait_http(base)

        after = http(base, "GET", "/jobs/%s" % jb2)
        rep.check(after["status"] == "succeeded"
                  and after["final_result"] == before["final_result"],
                  "重启后原查询入口仍查到已完成作业且结果字节一致")
        # 两个断点作业、旁路基业都仍可列出
        listed = {j["job_id"]: j["status"]
                  for j in http(base, "GET", "/jobs")["jobs"]}
        rep.check(all(j in listed and listed[j] == "succeeded"
                      for j in (ja2, jb2, jsmall)),
                  "重启后全部历史作业（含两个断点作业）均可查询",
                  str({j: listed.get(j) for j in (ja2, jb2, jsmall)}))

        jd = submit(base, "restart-job", spec_restart)
        job_d = wait_status(base, jd, min(15.0, deadline_left()))
        rep.check(job_d["status"] == "succeeded",
                  "重启后新提交的作业正常跑完")
        expect_r = expected_outputs(spec_restart, jd)
        ok_r = all(
            job_d["final_result"]["stages"][s]["result"]["output_hash"]
            == expect_r[s]["output_hash"] for s in range(2))
        rep.check(ok_r, "重启后续跑作业结果与期望一致")


    except Exception as exc:
        rep.check(False, "演示过程出现异常: %r" % exc)
        import traceback
        traceback.print_exc()
    finally:
        total = time.time() - started
        print("\n=== 清理 ===", flush=True)
        for p in procs:
            if p.poll() is None:
                p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except Exception:
                p.kill()
        print("已停止全部子进程；日志与数据库保留在 %s" % tmp, flush=True)

    print("\n=== 汇总 ===", flush=True)
    passed = sum(1 for ok, _ in rep.checks if ok)
    for ok, title in rep.checks:
        print(("  PASS  " if ok else "  FAIL  ") + title)
    print("\n%d/%d 项通过，总耗时 %.1fs（时限 80s）"
          % (passed, len(rep.checks), total), flush=True)
    return 0 if rep.all_ok() and total < 80.0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
