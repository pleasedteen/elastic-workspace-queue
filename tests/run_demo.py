#!/usr/bin/env python3
"""端到端自验证演示：自行启动队列网关与多个**只走 HTTP 访问边界**的工作进程，
在 80 秒内验证

1. 并行     —— 配额够用时，不同作业的小阶段在不同进程上并行执行；
2. 复用     —— 同一进程沿用已填好的私有工作区进入下一阶段（reuse 路径）；
3. 扩容互等 —— 多作业占着工作区互等扩容时，部分作业交还额度、重新装载接续
               （reload，构件经网关按租约下载），整批作业仍全部跑完，
               且与 reuse 结果一致；
4. 故障接手 —— 租约超时后其他进程从已确认阶段结果接手；
5. 访问边界 —— worker 不接触 SQLite/他人目录；凭证 + 租约令牌双重鉴权；
               只能读当前租约所需构件；知道他人作业号/进程名不能越权或
               借重试取回他人领取结果；租约失效后的新读写被拒绝；
               领取/确认重试在网关重启后仍返回原结果且只生效一次；
6. 重启续跑 —— 队列网关重启后，已完成结果字节一致可查，新作业正常跑完；
   并顺带冒烟现有 CLI（submit 之外的 list/status/result/enroll-worker）。

用法::

    python3 tests/run_demo.py

退出码 0 表示全部断言通过且总耗时 < 80s。
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from typing import Any

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from buildq import fixtures  # noqa: E402

HARD_DEADLINE = 75.0  # 秒，留 5 秒余量给进程清理，满足 80 秒要求
LEASE_TTL = 1.0       # 演示用短租约，故障接手/过期拒绝可在秒级观测


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------

def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def http(base: str, method: str, path: str, payload: Any = None) -> Any:
    """JSON 版请求（成功直接返回解析后的 body；HTTP 错误抛异常）。"""
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode())


def http_raw(base: str, method: str, path: str, payload: Any = None,
             headers: dict[str, str] | None = None,
             timeout: float = 10.0) -> tuple[int, bytes, dict[str, str]]:
    """返回 (status, raw_body, response_headers)，不抛 HTTPError。"""
    data = None
    hdrs = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(base + path, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read(), dict(resp.headers)
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read(), dict(exc.headers)


def http_json_raw(base: str, method: str, path: str, payload: Any = None,
                  headers: dict[str, str] | None = None) -> tuple[int, Any, dict]:
    status, raw, hdrs = http_raw(base, method, path, payload, headers)
    try:
        body = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        body = None
    return status, body, hdrs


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


def stage_artifacts(stage_spec: dict[str, Any], job_id: str, seq: int,
                    prev_result: dict[str, Any] | None) -> tuple[dict, bytes, bytes]:
    """在测试进程内真实跑一个夹具阶段，返回 (result, artifact.bin, manifest.json)。"""
    tmp = tempfile.mkdtemp(prefix="buildq-probe-ws-")
    try:
        ws = os.path.join(tmp, "ws")
        need = (int(stage_spec["workspace"]) if seq == 0
                else int(prev_result["next_need"]))
        fixtures.init_workspace(ws, job_id, seq, need,
                                prev_result["output_hash"] if prev_result else "empty")
        result = fixtures.run_stage(stage_spec, job_id, seq, ws, prev_result,
                                    simulate_sleep=False)
        with open(os.path.join(ws, fixtures.ARTIFACT_FILE), "rb") as fh:
            artifact = fh.read()
        with open(os.path.join(ws, fixtures.MANIFEST_FILE), "rb") as fh:
            manifest = fh.read()
        return result, artifact, manifest
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ---------------------------------------------------------------------------
# 进程启动（全部走新边界）
# ---------------------------------------------------------------------------

def start_server(db: str, port: int, quota: int, logf: Any,
                 artifact_root: str) -> subprocess.Popen:
    proc = subprocess.Popen(
        [sys.executable, "-m", "buildq.server", "--db", db,
         "--port", str(port), "--workspace-quota", str(quota),
         "--artifact-root", artifact_root, "--lease-ttl", str(LEASE_TTL)],
        cwd=ROOT, stdout=logf, stderr=subprocess.STDOUT)
    return proc


def enroll_worker(base: str, worker_id: str) -> str:
    status, body, _ = http_json_raw(base, "POST", "/worker/enroll",
                                    {"worker_id": worker_id})
    if status != 201 or not body or "secret" not in body:
        raise RuntimeError("注册 worker %s 失败：%s %s" % (worker_id, status, body))
    return body["secret"]


def start_worker(base: str, tmp: str, worker_id: str, logf: Any,
                 worker_cmds: list[list[str]] | None = None) -> subprocess.Popen:
    """注册凭证 → 写 worker 私有凭证文件(0600) → 以 --server/--cred-file 启动。

    worker 命令行里没有 --db：它无法也不需要直接读 SQLite。
    每个 worker 的工作区根目录是 tmp/homes/<id>/work，彼此隔离。
    """
    home = os.path.join(tmp, "homes", worker_id)
    os.makedirs(home, exist_ok=True)
    secret = enroll_worker(base, worker_id)
    cred_path = os.path.join(home, "cred.json")
    fd = os.open(cred_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump({"worker_id": worker_id, "secret": secret}, fh)
    os.chmod(cred_path, 0o600)
    workdir = os.path.join(home, "work")
    os.makedirs(workdir, exist_ok=True)
    cmd = [sys.executable, "-m", "buildq.worker", "--server", base,
           "--workdir", workdir, "--cred-file", cred_path,
           "--poll-interval", "0.2"]
    if worker_cmds is not None:
        worker_cmds.append(cmd)
    return subprocess.Popen(cmd, cwd=ROOT, stdout=logf, stderr=subprocess.STDOUT)


def stop_proc(proc: subprocess.Popen, timeout: float = 5.0) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def worker_auth(worker_id: str, secret: str, token: str | None = None) -> dict[str, str]:
    headers = {"X-Worker-Id": worker_id, "Authorization": "Bearer " + secret}
    if token:
        headers["X-Lease-Token"] = token
    return headers


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------

def main() -> int:
    started = time.time()
    tmp = tempfile.mkdtemp(prefix="buildq-demo-")
    db = os.path.join(tmp, "queue.db")
    artifact_root = os.path.join(tmp, "artifacts")
    logs = os.path.join(tmp, "logs")
    os.makedirs(logs, exist_ok=True)
    os.makedirs(artifact_root, exist_ok=True)
    port = _free_port()
    base = "http://127.0.0.1:%d" % port
    procs: list[subprocess.Popen] = []
    worker_cmds: list[list[str]] = []
    rep = Report()
    print("buildq 端到端演示（临时目录 %s，端口 %d，硬时限 %.0fs）"
          % (tmp, port, HARD_DEADLINE), flush=True)

    def deadline_left() -> float:
        return HARD_DEADLINE - (time.time() - started)

    try:
        # ---- 启动网关 + 3 个边界 worker（各自私有工作区/凭证） -------------
        srv_log = open(os.path.join(logs, "server.log"), "w", encoding="utf-8")
        server = start_server(db, port, 10, srv_log, artifact_root)
        procs.append(server)
        wait_http(base)
        regular_workers: list[subprocess.Popen] = []
        for i in range(3):
            lf = open(os.path.join(logs, "worker-%d.log" % i), "w", encoding="utf-8")
            w = start_worker(base, tmp, "worker-%d" % i, lf, worker_cmds)
            procs.append(w)
            regular_workers.append(w)
        print("已启动 1 个队列网关 + 3 个 HTTP 边界 worker（私有 home=%s）"
              % os.path.join(tmp, "homes"), flush=True)

        # =================================================================
        # 1. 并行 + 复用
        # =================================================================
        rep.section("1. 并行执行与工作区复用（quota=10，全部经 /worker 边界）")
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
                  "3 个三阶段作业全部成功（worker 不碰 SQLite）",
                  "状态=%s" % [j["status"] for j in jobs])
        rep.check(all("--db" not in cmd for cmd in worker_cmds[:3]),
                  "worker 进程命令行不含 --db，只通过 HTTP 边界领取/执行",
                  "cmd=%s" % " ".join(worker_cmds[0][1:6]))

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

        all_paths = []
        for j in jp:
            all_paths.extend(event_paths(base, j))
        rep.check("reuse" in all_paths and "fresh" in all_paths,
                  "运行记录区分 fresh 与 reuse 路径（私有工作区复用生效）",
                  "路径统计=%s" %
                  {p: all_paths.count(p) for p in sorted(set(all_paths))})

        ok_hash = all(
            j["final_result"]["stages"][s]["result"]["output_hash"]
            == expected_outputs(spec_parallel, j["job_id"])[s]["output_hash"]
            for j in jobs for s in range(3))
        rep.check(ok_hash, "复用路径最终产物与独立期望计算一致")
        rep.check(elapsed < 9.0, "并行带来可观测的耗时压缩",
                  "3 作业串行约需 12s，实际 %.1fs" % elapsed)

        # 私有工作区确实落在各 worker 自己的 home 下；网关构件库集中保存已确认构件
        private_ws = []
        for wid in ("worker-0", "worker-1", "worker-2"):
            root = os.path.join(tmp, "homes", wid, "work", "jobs")
            if os.path.isdir(root):
                for job_dir in os.listdir(root):
                    ws = os.path.join(root, job_dir, "ws")
                    if os.path.isdir(ws):
                        private_ws.append(ws)
        server_artifacts = sum(
            len(files) for _r, _d, files in os.walk(artifact_root))
        rep.check(len(private_ws) >= 3 and server_artifacts >= 6,
                  "worker 私有工作区与网关集中构件库各司其职",
                  "私有 ws 目录=%d 个，网关构件文件=%d 个"
                  % (len(private_ws), server_artifacts))

        # =================================================================
        # 2. 扩容互等 → 交还/重装（reload，构件经边界下载）
        # =================================================================
        rep.section("2. 扩容互等与工作区交还/重新装载（reload 构件走网关）")
        spec_big = {
            "stages": [
                {"name": "compile", "workspace": 3, "grow": 2,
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
                  "至少一个作业经 reload 路径接续（构件经 /worker 边界下载）",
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

        q = http(base, "GET", "/quota")
        rep.check(q["used"] <= q["total"] and q["used"] == 0,
                  "工作区额度守恒且作业完成后全额归还",
                  "total=%d used=%d" % (q["total"], q["used"]))

        # =================================================================
        # 3. 故障接手（租约超时；victim 也是边界 worker）
        # =================================================================
        rep.section("3. 租约超时后的故障接手（HTTP 心跳 + 边界构件重载）")
        for w in regular_workers:
            stop_proc(w)
            if w in procs:
                procs.remove(w)
        regular_workers.clear()
        spec_fo = {
            "stages": [
                {"name": "s0", "workspace": 2, "grow": 1,
                 "artifact": {"size": 1, "load": 48}, "sleep": 0.5},
                {"name": "s1", "grow": 1,
                 "artifact": {"size": 1, "load": 48}, "sleep": 0.5},
                # 最后一个阶段最长：victim 必然在该阶段运行中猝死，
                # 接手者没有已迁移的存续租约，只能走 reload 路径
                {"name": "s2", "grow": 0,
                 "artifact": {"size": 1, "load": 48}, "sleep": 4.0},
            ]
        }
        victim_log = open(os.path.join(logs, "victim.log"), "w", encoding="utf-8")
        victim = start_worker(base, tmp, "victim", victim_log, worker_cmds)
        procs.append(victim)
        jc = submit(base, "failover", spec_fo)
        victim_in_last_stage = False
        dl = time.time() + 10
        while time.time() < dl:
            ev = http(base, "GET", "/jobs/%s/events" % jc)["events"]
            if any(e.get("worker_id") == "victim"
                   and e["kind"] == "stage_claimed"
                   and json.loads(e["detail_json"]).get("seq") == 2
                   for e in ev):
                victim_in_last_stage = True
                break
            time.sleep(0.05)
        rep.check(victim_in_last_stage, "victim 进程已进入最后阶段")
        victim.kill()  # -9：无任何优雅清理，模拟猝死
        victim.wait(timeout=5)
        if victim in procs:
            procs.remove(victim)
        rescue_workers: list[subprocess.Popen] = []
        for i in range(3):
            lf = open(os.path.join(logs, "failover-worker-%d.log" % i),
                      "w", encoding="utf-8")
            w = start_worker(base, tmp, "rescue-%d" % i, lf, worker_cmds)
            procs.append(w)
            rescue_workers.append(w)

        job_c = wait_status(base, jc, min(20.0, deadline_left()))
        rep.check(job_c["status"] == "succeeded",
                  "victim 猝死后作业由健康边界进程接手并完成",
                  "最终状态=%s" % job_c["status"])
        ev_c = http(base, "GET", "/jobs/%s/events" % jc)["events"]
        rep.check(any(e["kind"] == "lease_expired" for e in ev_c),
                  "运行记录包含租约过期事件")
        takeover = [e for e in ev_c
                    if e["kind"] == "stage_claimed" and e.get("path") == "reload"]
        rep.check(len(takeover) >= 1,
                  "接手进程走 reload 路径、经边界下载已确认构件继续",
                  "reload claim 数=%d" % len(takeover))
        expect_fo = expected_outputs(spec_fo, jc)
        ok_fo = all(
            job_c["final_result"]["stages"][s]["result"]["output_hash"]
            == expect_fo[s]["output_hash"] for s in range(3))
        rep.check(ok_fo, "故障接手后的最终结果与期望一致")

        # =================================================================
        # 4. 队列网关重启（工作进程不动，HTTP 客户端带重试）
        # =================================================================
        rep.section("4. 网关重启后的持久化与续跑")
        before = http(base, "GET", "/jobs/%s" % ja)
        spec_restart = {
            "stages": [
                {"name": "r0", "workspace": 2, "grow": 1,
                 "artifact": {"size": 1, "load": 40}, "sleep": 1.0},
                {"name": "r1", "grow": 0,
                 "artifact": {"size": 1, "load": 40}, "sleep": 1.0},
            ]
        }
        stop_proc(server)
        if server in procs:
            procs.remove(server)
        srv_log.close()
        srv_log2 = open(os.path.join(logs, "server-restart.log"), "w", encoding="utf-8")
        server2 = start_server(db, port, 10, srv_log2, artifact_root)
        procs.append(server2)
        wait_http(base)

        after = http(base, "GET", "/jobs/%s" % ja)
        rep.check(after["status"] == "succeeded"
                  and after["final_result"] == before["final_result"],
                  "重启后已完成作业及结果仍可查询且字节一致")

        jd = submit(base, "restart-job", spec_restart)
        job_d = wait_status(base, jd, min(15.0, deadline_left()))
        rep.check(job_d["status"] == "succeeded",
                  "重启后新提交的作业由仍在运行的 worker 正常跑完")
        expect_r = expected_outputs(spec_restart, jd)
        ok_r = all(
            job_d["final_result"]["stages"][s]["result"]["output_hash"]
            == expect_r[s]["output_hash"] for s in range(2))
        rep.check(ok_r, "重启后续跑作业结果与期望一致")

        # CLI 冒烟：现有提交方命令在新网关下照常工作
        cli_list = subprocess.run(
            [sys.executable, "-m", "buildq.cli", "--base", base, "list"],
            cwd=ROOT, capture_output=True, text=True, timeout=15)
        cli_status = subprocess.run(
            [sys.executable, "-m", "buildq.cli", "--base", base, "status", jd],
            cwd=ROOT, capture_output=True, text=True, timeout=15)
        cli_enroll = subprocess.run(
            [sys.executable, "-m", "buildq.cli", "--base", base,
             "enroll-worker", "--worker-id", "cli-probe",
             "--cred-file", os.path.join(tmp, "homes", "cli-probe", "cred.json")],
            cwd=ROOT, capture_output=True, text=True, timeout=15)
        cli_cred_ok = (cli_enroll.returncode == 0
                       and os.path.isfile(os.path.join(tmp, "homes", "cli-probe", "cred.json"))
                       and (os.stat(os.path.join(tmp, "homes", "cli-probe", "cred.json")).st_mode
                            & 0o777) == 0o600)
        rep.check(cli_list.returncode == 0 and '"job_id"' in cli_list.stdout
                  and cli_status.returncode == 0 and '"succeeded"' in cli_status.stdout,
                  "现有 CLI list/status 正常（HTTP 提交/查询接口保持兼容）",
                  "list rc=%s status rc=%s" % (cli_list.returncode, cli_status.returncode))
        rep.check(cli_cred_ok, "CLI enroll-worker 可签发 0600 凭证文件",
                  "rc=%s %s" % (cli_enroll.returncode, cli_enroll.stderr.strip()[:120]))

        # =================================================================
        # 5. 新访问边界：鉴权 / 最小构件范围 / 越权与重试隔离 / 过期拒绝 /
        #    幂等重试跨网关重启且只生效一次
        # =================================================================
        rep.section("5. 访问边界安全与幂等（黑盒 HTTP 探针，不直接碰 SQLite）")
        # 停掉所有常驻 worker，使本节的探针驱动流程无竞争、可确定性断言
        for w in rescue_workers:
            stop_proc(w)
            if w in procs:
                procs.remove(w)
        rescue_workers.clear()

        sec_a = enroll_worker(base, "probe-a")
        sec_b = enroll_worker(base, "probe-b")
        HA = worker_auth("probe-a", sec_a)
        HB = worker_auth("probe-b", sec_b)
        rep.check(True, "两个探针 worker 经 /worker/enroll 取得独立凭证")

        spec_sec = {
            "stages": [
                {"name": "sec0", "workspace": 2, "grow": 1,
                 "artifact": {"size": 1, "load": 64}, "sleep": 0.0},
                {"name": "sec1", "grow": 0,
                 "artifact": {"size": 1, "load": 64}, "sleep": 0.0},
            ]
        }
        sec_jid = submit(base, "boundary-job", spec_sec)
        exp_sec = expected_outputs(spec_sec, sec_jid)
        r0, art0, man0 = stage_artifacts(spec_sec["stages"][0], sec_jid, 0, None)
        r1, art1, man1 = stage_artifacts(spec_sec["stages"][1], sec_jid, 1, exp_sec[0])

        # 5.1 幂等领取：同一 request_id 重试返回同一原结果
        st, body, hdrs = http_json_raw(
            base, "POST", "/worker/claims", {"request_id": "sec-claim-0"}, HA)
        rep.check(st == 200 and body and body["claim"] is not None
                  and body["claim"]["seq"] == 0 and body["claim"]["path"] == "fresh",
                  "探针 A 经边界领取 stage0", "status=%s" % st)
        g0 = body["claim"]
        st, body2, hdrs2 = http_json_raw(
            base, "POST", "/worker/claims", {"request_id": "sec-claim-0"}, HA)
        rep.check(st == 200 and body2["claim"]["token"] == g0["token"]
                  and body2["claim"]["stage_id"] == g0["stage_id"]
                  and hdrs2.get("Idempotent-Replay") == "true",
                  "领取响应丢失后用同一 request_id 重试，取回同一租约原结果",
                  "token 一致=%s replay 头=%s"
                  % (body2["claim"]["token"] == g0["token"],
                     hdrs2.get("Idempotent-Replay")))

        # 5.2 幂等确认（携带构件）：重试返回同一成功响应
        comp0 = {
            "request_id": "sec-complete-0", "fencing": g0["fencing"], "result": r0,
            "artifact_b64": base64.b64encode(art0).decode("ascii"),
            "manifest_b64": base64.b64encode(man0).decode("ascii"),
        }
        url_c0 = "/worker/leases/%s/complete" % g0["stage_id"]
        st, ok0, _ = http_json_raw(base, "POST", url_c0, comp0,
                                   worker_auth("probe-a", sec_a, g0["token"]))
        rep.check(st == 200 and ok0 and ok0.get("ok") is True
                  and ok0.get("job_status") == "running",
                  "stage0 确认成功并上传已确认构件", "status=%s body=%s" % (st, ok0))
        st, ok0b, hdrs_c0 = http_json_raw(base, "POST", url_c0, comp0,
                                          worker_auth("probe-a", sec_a, g0["token"]))
        rep.check(st == 200 and ok0b == ok0 and hdrs_c0.get("Idempotent-Replay") == "true",
                  "确认响应丢失后同请求重试返回原确认结果（不重复确认）")

        # 5.3 领取 stage1（服务端判定 reload），构件读取严格限定于本租约之前阶段
        st, body, _ = http_json_raw(
            base, "POST", "/worker/claims", {"request_id": "sec-claim-1"}, HA)
        g1 = body["claim"]
        rep.check(st == 200 and g1["seq"] == 1 and g1["path"] == "reload"
                  and g1["prev_result"]["output_hash"] == r0["output_hash"],
                  "stage1 领取为 reload 且响应内带上一阶段已确认结果")
        thA1 = worker_auth("probe-a", sec_a, g1["token"])
        st, listing, _ = http_json_raw(
            base, "GET", "/worker/leases/%s/artifacts" % g1["stage_id"], headers=thA1)
        rep.check(st == 200 and any(a["seq"] == 0 for a in listing["artifacts"]),
                  "租约构件列表只暴露当前阶段之前的已确认构件",
                  "current_seq=%s" % (listing or {}).get("current_seq"))
        st, data, art_hdrs = http_raw(
            base, "GET",
            "/worker/leases/%s/artifacts/0/artifact.bin" % g1["stage_id"],
            headers=thA1)
        rep.check(st == 200 and data == art0
                  and art_hdrs.get("X-Artifact-Sha256") == hashlib.sha256(art0).hexdigest(),
                  "凭当前租约令牌读到所需的 stage0 构件且字节/摘要一致")

        # 5.4 越权拒绝矩阵
        st, b_no_tok, _ = http_json_raw(
            base, "GET",
            "/worker/leases/%s/artifacts/0/artifact.bin" % g1["stage_id"], headers=HA)
        rep.check(st in (401, 403), "无租约令牌读取构件被拒", "status=%s code=%s"
                  % (st, (b_no_tok or {}).get("code")))
        st, b_bad_tok, _ = http_json_raw(
            base, "GET",
            "/worker/leases/%s/artifacts/0/artifact.bin" % g1["stage_id"],
            headers=worker_auth("probe-a", sec_a, "0" * 32))
        rep.check(st == 403, "伪造租约令牌读取构件被拒",
                  "status=%s code=%s" % (st, (b_bad_tok or {}).get("code")))
        st, b_other_id, _ = http_json_raw(
            base, "GET",
            "/worker/leases/%s/artifacts/0/artifact.bin" % g1["stage_id"],
            headers=HB | {"X-Lease-Token": g1["token"]})
        rep.check(st == 403, "持有正确租约令牌但 worker 身份不同仍被拒（知道进程名无用）",
                  "status=%s code=%s" % (st, (b_other_id or {}).get("code")))
        st, b_scope, _ = http_json_raw(
            base, "GET",
            "/worker/leases/%s/artifacts/1/artifact.bin" % g1["stage_id"],
            headers=thA1)
        rep.check(st == 403 and (b_scope or {}).get("code") == "artifact_out_of_scope",
                  "不能读取当前阶段自身/未来阶段的构件（最小范围）",
                  "status=%s code=%s" % (st, (b_scope or {}).get("code")))

        # 5.5 知道另一个作业号/阶段号也不能越权读它的构件；
        #     且用别人的 request_id 在自己的凭证命名空间里重试，拿不到他人领取结果
        other_jid = submit(base, "boundary-other", spec_sec)
        rO0, artO0, _manO0 = stage_artifacts(spec_sec["stages"][0], other_jid, 0, None)
        st, bodyO, _ = http_json_raw(
            base, "POST", "/worker/claims", {"request_id": "other-claim-0"}, HB)
        gO0 = bodyO["claim"]
        compO0 = {
            "request_id": "other-complete-0", "fencing": gO0["fencing"], "result": rO0,
            "artifact_b64": base64.b64encode(artO0).decode("ascii"),
        }
        st, okO0, _ = http_json_raw(
            base, "POST", "/worker/leases/%s/complete" % gO0["stage_id"], compO0,
            worker_auth("probe-b", sec_b, gO0["token"]))
        rep.check(st == 200 and okO0.get("ok"), "探针 B 完成另一个作业的 stage0",
                  "status=%s" % st)
        # A 拿着自己的 g1 令牌，却在路径里写 B 作业的 stage_id
        st, data_cross, _ = http_raw(
            base, "GET",
            "/worker/leases/%s/artifacts/0/artifact.bin" % gO0["stage_id"],
            headers=worker_auth("probe-a", sec_a, g1["token"]))
        rep.check(st >= 400 and data_cross != artO0,
                  "知道他人作业号/阶段号也不能借路径越权读取其构件",
                  "status=%s" % st)
        # B 用 A 的 request_id 字符串重试领取：幂等键按 (凭证身份, request_id) 隔离
        st, body_ns, _ = http_json_raw(
            base, "POST", "/worker/claims", {"request_id": "sec-claim-0"}, HB)
        rb = body_ns["claim"]
        rep.check(st == 200 and (rb is None or
                                 (rb["token"] != g0["token"]
                                  and rb["stage_id"] != g0["stage_id"])),
                  "重试同一 request_id 不会取回他人（probe-a）的领取结果",
                  "B 得到 claim=%s" % (None if rb is None else rb["stage_id"]))

        # 5.6 网关重启：同一请求重试仍查到原结果，且调度效果只有一次
        stop_proc(server2)
        if server2 in procs:
            procs.remove(server2)
        srv_log2.close()
        srv_log3 = open(os.path.join(logs, "server-boundary-restart.log"),
                         "w", encoding="utf-8")
        server3 = start_server(db, port, 10, srv_log3, artifact_root)
        procs.append(server3)
        wait_http(base)

        st, body, hdrs = http_json_raw(
            base, "POST", "/worker/claims", {"request_id": "sec-claim-0"}, HA)
        rep.check(st == 200 and body["claim"]["token"] == g0["token"]
                  and body["claim"]["stage_id"] == g0["stage_id"],
                  "网关重启后重试原领取请求仍返回首次租约（同一 token）")
        st, ok0r, hdrs = http_json_raw(base, "POST", url_c0, comp0,
                                       worker_auth("probe-a", sec_a, g0["token"]))
        rep.check(st == 200 and ok0r == ok0,
                  "网关重启后重试原确认请求仍返回首次确认结果")
        ev_sec = http(base, "GET", "/jobs/%s/events" % sec_jid)["events"]
        claim_g0 = [e for e in ev_sec if e["kind"] == "stage_claimed"
                    and e["stage_id"] == g0["stage_id"]]
        succ_g0 = [e for e in ev_sec if e["kind"] == "stage_succeeded"
                   and e["stage_id"] == g0["stage_id"]]
        rep.check(len(claim_g0) == 1 and len(succ_g0) == 1,
                  "幂等重放没有产生第二次调度/确认效果",
                  "g0 stage claim 事件=%d success 事件=%d"
                  % (len(claim_g0), len(succ_g0)))

        # 5.7 租约失效后发起的新读写被拒绝。
        # 先等 5.3 的 g1 / 5.5 的 other 租约（TTL=1s）自然过期并被回收，
        # 再领取一个新租约 g1b，然后轮询直到它失效，观测“过期读/写必被拒”。
        time.sleep(LEASE_TTL + 0.6)

        def probe_claim_until(headers: dict[str, str], prefix: str,
                               want_seq: int, timeout: float = 6.0) -> dict[str, Any]:
            dl = time.time() + timeout
            n = 0
            while time.time() < dl:
                n += 1
                st, body, _ = http_json_raw(
                    base, "POST", "/worker/claims",
                    {"request_id": "%s-%d" % (prefix, n)}, headers)
                claim = (body or {}).get("claim")
                if st == 200 and claim is not None and claim.get("seq") == want_seq:
                    return claim
                time.sleep(0.15)
            raise AssertionError("探针在 %.1fs 内未领取到 seq=%d（最后 st=%s body=%s）"
                                 % (timeout, want_seq, st, body))

        g1b = probe_claim_until(HA, "sec-claim-1b", 1)
        rep.check(True, "过期拒绝探针：重新领取 stage1（g1b fencing=%s）"
                  % g1b["fencing"])

        # 轮询构件读取直到租约失效（过期瞬间可能是 lease_expired，
        # 也可能已被后台 reaper 回收为 lease_forbidden——两者都必须拒绝）
        read_status = read_code = None
        dl = time.time() + 4.0
        while time.time() < dl:
            read_status, b_exp_read, _ = http_json_raw(
                base, "GET",
                "/worker/leases/%s/artifacts/0/artifact.bin" % g1b["stage_id"],
                headers=worker_auth("probe-a", sec_a, g1b["token"]))
            read_code = (b_exp_read or {}).get("code")
            if read_status >= 400:
                break
            time.sleep(0.1)
        rep.check(read_status in (403, 409)
                  and str(read_code).startswith("lease"),
                  "租约失效后新的构件读取被拒绝",
                  "status=%s code=%s" % (read_status, read_code))

        exp_comp = {
            "request_id": "sec-complete-1-expired", "fencing": g1b["fencing"],
            "result": r1, "artifact_b64": base64.b64encode(art1).decode("ascii"),
        }
        st, b_exp_write, _ = http_json_raw(
            base, "POST", "/worker/leases/%s/complete" % g1b["stage_id"],
            exp_comp, worker_auth("probe-a", sec_a, g1b["token"]))
        write_code = (b_exp_write or {}).get("code")
        rep.check(st in (403, 409) and str(write_code).startswith("lease"),
                  "租约失效后新的确认写入被拒绝",
                  "status=%s code=%s" % (st, write_code))

        # 5.8 重新领取接手 stage1（领取前的 opportunistic reap 会回收 g1b），
        # 凭新租约读到构件并确认，作业跑完且哈希一致
        g1c = probe_claim_until(HA, "sec-claim-1c", 1)
        rep.check(g1c["path"] == "reload",
                  "失效租约被回收后，探针以新租约 reload 接手 stage1",
                  "path=%s fencing=%s" % (g1c["path"], g1c["fencing"]))
        st, data, _ = http_raw(
            base, "GET",
            "/worker/leases/%s/artifacts/0/artifact.bin" % g1c["stage_id"],
            headers=worker_auth("probe-a", sec_a, g1c["token"]))
        rep.check(st == 200 and data == art0, "新租约可读取接续所需的已确认构件")
        comp1 = {
            "request_id": "sec-complete-1c", "fencing": g1c["fencing"], "result": r1,
            "artifact_b64": base64.b64encode(art1).decode("ascii"),
            "manifest_b64": base64.b64encode(man1).decode("ascii"),
        }
        st, ok1, _ = http_json_raw(
            base, "POST", "/worker/leases/%s/complete" % g1c["stage_id"], comp1,
            worker_auth("probe-a", sec_a, g1c["token"]))
        rep.check(st == 200 and ok1.get("job_status") == "succeeded",
                  "探针经边界完成 stage1，边界作业成功", "status=%s %s" % (st, ok1))
        job_sec = wait_status(base, sec_jid, min(10.0, deadline_left()))
        ok_sec = all(
            job_sec["final_result"]["stages"][s]["result"]["output_hash"]
            == exp_sec[s]["output_hash"] for s in range(2))
        rep.check(job_sec["status"] == "succeeded" and ok_sec,
                  "边界探针驱动的作业最终结果与确定性期望一致")
        # 网关构件库中确有该作业两阶段的已确认构件文件（集中持有、按租约发放）
        sec_art_files = []
        for seq in range(2):
            d = os.path.join(artifact_root, sec_jid, str(seq))
            if os.path.isdir(d):
                sec_art_files.extend(os.listdir(d))
        rep.check(fixtures.ARTIFACT_FILE in sec_art_files
                  and fixtures.MANIFEST_FILE in sec_art_files,
                  "已确认构件由网关集中持久化（worker 本地不共享目录）",
                  "files=%s" % sorted(set(sec_art_files)))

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
        print("已停止全部子进程；日志与数据保留在 %s" % tmp, flush=True)

    print("\n=== 汇总 ===", flush=True)
    passed = sum(1 for ok, _ in rep.checks if ok)
    for ok, title in rep.checks:
        print(("  PASS  " if ok else "  FAIL  ") + title)
    print("\n%d/%d 项通过，总耗时 %.1fs（时限 80s）"
          % (passed, len(rep.checks), total), flush=True)
    return 0 if rep.all_ok() and total < 80.0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
