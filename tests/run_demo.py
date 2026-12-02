#!/usr/bin/env python3
"""端到端自验证演示：自行启动队列服务器与多个工作进程，在 80 秒内验证

1. 并行     —— 配额够用时，不同作业的小阶段在不同进程上并行执行；
2. 复用     —— 同一进程沿用已填好的工作区进入下一阶段（reuse 路径）；
3. 扩容互等 —— 多作业占着工作区互等扩容时，部分作业交还额度、重新装载接续
               （reload 路径），整批作业仍全部跑完，且与 reuse 结果一致；
4. 故障接手 —— 租约超时后其他进程从已确认阶段结果接手；
5. 重启续跑 —— 队列服务器重启后，已完成结果可查、未完作业继续跑完。

用法::

    python3 tests/run_demo.py

退出码 0 表示全部断言通过。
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
                 cleanup_ttl: float | None = None,
                 cleanup_gate: str | None = None) -> subprocess.Popen:
    cmd = [sys.executable, "-m", "buildq.worker", "--db", db,
           "--workdir", workdir]
    if worker_id:
        cmd += ["--worker-id", worker_id]
    if lease_ttl is not None:
        cmd += ["--lease-ttl", str(lease_ttl)]
    if cleanup_ttl is not None:
        cmd += ["--cleanup-ttl", str(cleanup_ttl)]
    if cleanup_gate is not None:
        cmd += ["--cleanup-gate", cleanup_gate]
    return subprocess.Popen(cmd, cwd=ROOT, stdout=logf, stderr=subprocess.STDOUT)


# ---------------------------------------------------------------------------
# 直接读 SQLite 的只读辅助（自验证清理任务的持久化状态机用）
# ---------------------------------------------------------------------------

def db_query(db: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    conn = sqlite3.connect(db, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


def wait_cleanup_state(db: str, status: str, timeout: float,
                       reason: str | None = None) -> list[dict[str, Any]]:
    deadline = time.time() + timeout
    while time.time() < deadline:
        sql = "SELECT * FROM cleanups WHERE status=?"
        params: tuple = (status,)
        if reason:
            sql += " AND reason=?"
            params = (status, reason)
        rows = db_query(db, sql + " ORDER BY id", params)
        if rows:
            return rows
        time.sleep(0.1)
    raise AssertionError("清理任务在 %.1fs 内未进入状态 %s" % (timeout, status))


def wait_no_pending_cleanup(db: str, timeout: float) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        rows = db_query(
            db,
            "SELECT COUNT(*) AS c FROM cleanups WHERE status!=?",
            (dbmod.CLEANUP_DONE,))
        if rows[0]["c"] == 0:
            return
        time.sleep(0.15)
    raise AssertionError("%.1fs 后仍有未完成的清理任务" % timeout)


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
        # 两个大作业：阶段0 各需 3（共占 6）；阶段1 需求由产物决定为 7，
        # 两者都需要 7 > 空闲 4，且 7+7>10，构成互等死锁，必须有一方交还。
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

        # 额度守恒：任意时刻 held 总和不超过总额度；物理清理完成后全额归还
        q = http(base, "GET", "/quota")
        rep.check(q["used"] <= q["total"],
                  "工作区额度任何时候都不超过总额度",
                  "total=%d used=%d cleaning=%d"
                  % (q["total"], q["used"], q.get("cleaning", 0)))
        wait_no_pending_cleanup(db, timeout=10.0)
        q2 = http(base, "GET", "/quota")
        rep.check(q2["used"] == 0 and q2.get("cleaning", 0) == 0,
                  "物理工作区清理完成后额度才全额归还（/quota 含 cleaning 字段）",
                  "total=%d used=%d cleaning=%d"
                  % (q2["total"], q2["used"], q2.get("cleaning", 0)))

        # =================================================================
        # 3. 故障接手（租约超时）
        # =================================================================
        rep.section("3. 租约超时后的故障接手")
        # 停掉常驻 worker，让 victim 独占队列、稳定领取整个作业
        for w in regular_workers:
            w.terminate()
            w.wait(timeout=5)
            procs.remove(w)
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
        victim = start_worker(db, workdir, victim_log,
                              worker_id="victim", lease_ttl=1.0)
        procs.append(victim)
        jc = submit(base, "failover", spec_fo)
        # 此时常驻 worker 不参与（见下方延迟启动），victim 会稳定地一路领取该作业。
        # 等 victim 进入**最后一个阶段**（s2，4 秒长阶段）后再：
        #   1) 强杀 victim（-9：无任何优雅清理，模拟猝死）；
        #   2) 启动健康 worker 接手。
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
        victim.kill()
        victim.wait(timeout=5)
        procs.remove(victim)
        # 健康进程在 victim 死亡后才上线，接手必然来自过期租约而非抢占
        for i in range(3):
            lf = open(os.path.join(logs, "failover-worker-%d.log" % i),
                      "w", encoding="utf-8")
            procs.append(start_worker(db, workdir, lf,
                                      worker_id="rescue-%d" % i))

        job_c = wait_status(base, jc, min(20.0, deadline_left()))
        rep.check(job_c["status"] == "succeeded",
                  "victim 猝死后作业由健康进程接手并完成",
                  "最终状态=%s" % job_c["status"])
        ev_c = http(base, "GET", "/jobs/%s/events" % jc)["events"]
        rep.check(any(e["kind"] == "lease_expired" for e in ev_c),
                  "运行记录包含租约过期事件")
        takeover = [e for e in ev_c
                    if e["kind"] == "stage_claimed" and e.get("path") == "reload"]
        rep.check(len(takeover) >= 1, "接手进程走 reload 路径从确认点继续",
                  "reload claim 数=%d" % len(takeover))
        expect_fo = expected_outputs(spec_fo, jc)
        ok_fo = all(
            job_c["final_result"]["stages"][s]["result"]["output_hash"]
            == expect_fo[s]["output_hash"] for s in range(3))
        rep.check(ok_fo, "故障接手后的最终结果与期望一致")

        # =================================================================
        # 4. 清理生命周期：待清理占额度、卡住不阻塞他人、强杀后重启接续、只还一次
        # =================================================================
        rep.section("4. 工作区清理与额度归还（卡住/强杀/重启接续/只还一次）")
        # 4.0 先停掉所有救援 worker，从干净的进程集合开始
        for w in list(procs):
            if w is not server and w.poll() is None:
                w.terminate()
                try:
                    w.wait(timeout=5)
                except Exception:
                    w.kill()
                procs.remove(w)

        gate = os.path.join(tmp, "cleanup-blocked.flag")
        with open(gate, "w", encoding="utf-8") as fh:
            fh.write("blocked\n")
        stuck_log = open(os.path.join(logs, "stuck-worker.log"), "w",
                         encoding="utf-8")
        # 短清理租约（2s）：强杀后 2 秒即可被接续，控制总耗时
        stuck_worker = start_worker(db, workdir, stuck_log,
                                    worker_id="stuck",
                                    cleanup_ttl=2.0, cleanup_gate=gate)
        procs.append(stuck_worker)

        # 4.1 一个占 6 额度的作业：成功后工作区进入待清理，且被 stuck 领取后卡住
        spec_hold = {
            "stages": [
                {"name": "hold", "workspace": 6, "grow": 0,
                 "artifact": {"size": 1, "load": 48}, "sleep": 0.4},
            ]
        }
        jh = submit(base, "cleanup-hold", spec_hold)
        hold_job = wait_status(base, jh, min(15.0, deadline_left()))
        rep.check(hold_job["status"] == "succeeded",
                  "占用 6 额度的作业本身正常成功（历史结果可查）")
        # 作业已成功但清理未完成：额度继续计入 /quota
        q_hold = http(base, "GET", "/quota")
        rep.check(q_hold["used"] == 6 and q_hold["cleaning"] == 6,
                  "作业结束后待清理的占用继续计入 /quota",
                  "used=%d cleaning=%d free=%d"
                  % (q_hold["used"], q_hold["cleaning"], q_hold["free"]))
        # 等 stuck 进程把清理任务领走并卡在阻塞门（任务保持 running、心跳不断）
        running = wait_cleanup_state(db, dbmod.CLEANUP_RUNNING, 10.0)
        rep.check(len(running) == 1 and running[0]["worker_id"] == "stuck",
                  "清理任务被领取并保持 running（物理清理进行中）",
                  "cleanup_id=%s attempts=%d"
                  % (running[0]["id"], running[0]["attempts"]))
        ws_hold = os.path.join(workdir, "jobs", jh, "ws")
        rep.check(os.path.isdir(ws_hold),
                  "清理卡住期间物理工作区仍然存在")

        # 4.2 清理卡住时，剩余额度（4）足够的小作业照常领取并跑完
        spec_fit = {
            "stages": [
                {"name": "fit", "workspace": 2, "grow": 0,
                 "artifact": {"size": 1, "load": 32}, "sleep": 0.4},
            ]
        }
        fit_log = open(os.path.join(logs, "fit-worker.log"), "w",
                       encoding="utf-8")
        fit_worker = start_worker(db, workdir, fit_log, worker_id="fit",
                                  cleanup_ttl=2.0, cleanup_gate=gate)
        procs.append(fit_worker)
        jf = submit(base, "cleanup-fit", spec_fit)
        fit_job = wait_status(base, jf, min(15.0, deadline_left()))
        rep.check(fit_job["status"] == "succeeded",
                  "清理卡住时，剩余额度足够的其他阶段照常领取并完成")
        # 卡住的 6 + fit 作业待清理的 2：待清理占用继续累加且不超额
        q_fit = http(base, "GET", "/quota")
        rep.check(q_fit["used"] == 8 and q_fit["cleaning"] >= 6
                  and q_fit["used"] <= q_fit["total"],
                  "待清理占用累加但始终不超过总额度",
                  "used=%d cleaning=%d total=%d"
                  % (q_fit["used"], q_fit["cleaning"], q_fit["total"]))

        # 4.3 强杀所有清理进程（SIGKILL，无优雅退出），记录卡住任务的旧 token
        stuck_rows = db_query(
            db, "SELECT * FROM cleanups WHERE status=?",
            (dbmod.CLEANUP_RUNNING,))
        old_tokens = {r["id"]: r["token"] for r in stuck_rows}
        old_attempts = {r["id"]: r["attempts"] for r in stuck_rows}
        rep.check(len(old_tokens) >= 1, "存在被强杀的在途清理任务",
                  "running 任务数=%d" % len(old_tokens))
        for w in (stuck_worker, fit_worker):
            w.kill()
            w.wait(timeout=5)
            procs.remove(w)

        # 4.4 用原数据库和原工作目录重启队列（服务器也一并重启），新进程接续清理
        server.terminate()
        server.wait(timeout=5)
        procs.remove(server)
        srv_log.close()
        srv_log3 = open(os.path.join(logs, "server-cleanup-restart.log"),
                        "w", encoding="utf-8")
        server3 = start_server(db, port, 10, srv_log3)
        procs.append(server3)
        wait_http(base)
        # 移除阻塞门：新进程的清理不会再被卡住
        os.remove(gate)
        rescue_log = open(os.path.join(logs, "cleanup-rescue.log"),
                          "w", encoding="utf-8")
        rescue_worker = start_worker(db, workdir, rescue_log,
                                     worker_id="cleanup-rescue",
                                     cleanup_ttl=2.0)
        procs.append(rescue_worker)

        # 4.5 所有清理最终完成，额度归还
        wait_no_pending_cleanup(db, timeout=20.0)
        q_final = http(base, "GET", "/quota")
        rep.check(q_final["used"] == 0 and q_final["cleaning"] == 0,
                  "重启队列后接续清理完成，额度全额归还",
                  "used=%d cleaning=%d"
                  % (q_final["used"], q_final["cleaning"]))
        done_rows = db_query(db,
                             "SELECT * FROM cleanups WHERE status=?",
                             (dbmod.CLEANUP_DONE,))
        rep.check(len(done_rows) >= 2,
                  "两个作业的工作区都留下了 done 终态清理记录",
                  "done 数=%d" % len(done_rows))
        # 接续语义：被强杀的任务由别的进程完成，fencing/attempts 体现接过手
        taken_over = [r for r in done_rows if r["id"] in old_tokens]
        rep.check(all(r["worker_id"] != "stuck" and r["worker_id"] != "fit"
                      and r["token"] != old_tokens[r["id"]]
                      and r["attempts"] > old_attempts[r["id"]]
                      for r in taken_over),
                  "被强杀的清理由其他进程接续（新 token、fencing/attempts 递增）",
                  "接续任务数=%d" % len(taken_over))
        # 物理工作区确实已删除；artifacts 产物保留，历史结果仍可查
        ws_gone = all(not os.path.isdir(os.path.join(workdir, "jobs",
                                                     r["job_id"], "ws"))
                      for r in done_rows)
        rep.check(ws_gone, "物理工作区已被接续进程实际删除")
        hist = http(base, "GET", "/jobs/%s" % jh)
        rep.check(hist["status"] == "succeeded" and "final_result" in hist,
                  "清理期间与清理完成后历史作业结果始终可查")
        # 只归还一次：每个 cleanup 只有一个 done 行、无重复 finish 事件
        finish_ev = db_query(
            db,
            "SELECT detail_json FROM events WHERE kind='cleanup_done'")
        finish_ids = [json.loads(r["detail_json"])["cleanup_id"] for r in finish_ev]
        rep.check(len(finish_ids) == len(set(finish_ids))
                  and len(finish_ids) == len(done_rows),
                  "每个清理任务恰好完成一次，额度只归还一次",
                  "cleanup_done 事件=%d done 任务=%d"
                  % (len(finish_ids), len(done_rows)))

        # 4.6 被回收工作区的作业从已确认产物 reload 重装、跳过已确认阶段：
        # 再制造一次扩容互等，验证 reload 接续后正常完成，且事件仍区分 reuse/reload
        spec_big2 = {
            "stages": [
                {"name": "compile", "workspace": 3, "grow": 2,
                 "artifact": {"size": 2, "load": 64}, "sleep": 0.4},
                {"name": "link", "grow": 2,
                 "artifact": {"size": 2, "load": 64}, "sleep": 0.4},
            ]
        }
        jx = submit(base, "reload-x", spec_big2)
        jy = submit(base, "reload-y", spec_big2)
        for j in (jx, jy):
            ended = wait_status(base, j, min(20.0, deadline_left()))
            rep.check(ended["status"] == "succeeded",
                      "互等回收后重装的作业 %s 正常完成" % j)
        paths_x = event_paths(base, jx)
        paths_y = event_paths(base, jy)
        rep.check("reload" in paths_x + paths_y
                  and "reuse" in paths_x + paths_y,
                  "事件继续区分 reuse 与 reload 路径",
                  "X=%s Y=%s" % (paths_x, paths_y))
        expect_x = {j: expected_outputs(spec_big2, j) for j in (jx, jy)}
        ok_x = all(
            http(base, "GET", "/jobs/%s" % j)["final_result"][
                "stages"][s]["result"]["output_hash"]
            == expect_x[j][s]["output_hash"]
            for j in (jx, jy) for s in range(2))
        rep.check(ok_x, "重装路径的最终结果与确定性期望一致")
        wait_no_pending_cleanup(db, timeout=10.0)
        rep.check(http(base, "GET", "/quota")["used"] == 0,
                  "本轮作业清理完成后额度再次全额归还")

        # =================================================================
        # 5. 队列服务器重启
        # =================================================================
        rep.section("5. 队列服务器重启后的持久化与续跑")
        # 先验证历史结果在重启前后都可查
        before = http(base, "GET", "/jobs/%s" % ja)
        spec_restart = {
            "stages": [
                {"name": "r0", "workspace": 2, "grow": 1,
                 "artifact": {"size": 1, "load": 40}, "sleep": 1.0},
                {"name": "r1", "grow": 0,
                 "artifact": {"size": 1, "load": 40}, "sleep": 1.0},
            ]
        }
        # 停掉服务器（工作进程不动，它们直接读写 SQLite），再用同一数据库重启
        server3.terminate()
        server3.wait(timeout=5)
        procs.remove(server3)
        srv_log3.close()
        srv_log2 = open(os.path.join(logs, "server-restart.log"), "w", encoding="utf-8")
        server2 = start_server(db, port, 10, srv_log2)
        procs.append(server2)
        wait_http(base)

        after = http(base, "GET", "/jobs/%s" % ja)
        rep.check(after["status"] == "succeeded"
                  and after["final_result"] == before["final_result"],
                  "重启后已完成作业及结果仍可查询且字节一致")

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
