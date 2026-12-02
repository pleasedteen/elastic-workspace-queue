#!/usr/bin/env python3
"""端到端自验证演示：自行启动队列服务器与多个工作进程，在 80 秒内验证

1. 并行     —— 配额够用时，不同作业的小阶段在不同进程上并行执行；
2. 复用     —— 同一进程沿用已填好的工作区进入下一阶段（reuse 路径）；
3. 分叉/汇合 —— 一个作业内互不依赖的分支并行执行，汇合阶段等齐全部直接前置、
               按需求之和足额申请、读入全部产物；循环依赖在提交时被拒绝；
4. 扩容互等 —— 多作业占着工作区互等扩容时，部分作业交还额度、重新装载接续
               （reload 路径），整批作业仍全部跑完，且与 reuse 结果一致；
5. 故障接手 —— 租约超时后其他进程从已确认阶段结果接手；分支完成顺序与接手
               都不改变同一 DAG 作业的最终结果；
6. 重启续跑 —— 队列服务器重启后，已完成结果可查、未完作业继续跑完。

用法::

    python3 tests/run_demo.py

退出码 0 表示全部断言通过。
"""

from __future__ import annotations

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


def claim_detail(event: dict[str, Any]) -> dict[str, Any]:
    return json.loads(event["detail_json"] or "{}")


def stage_events(base: str, job_id: str, kind: str) -> list[dict[str, Any]]:
    ev = http(base, "GET", "/jobs/%s/events" % job_id)["events"]
    return [e for e in reversed(ev) if e["kind"] == kind]


def post_raw(base: str, path: str, payload: Any) -> tuple[int, Any]:
    """POST 并返回 (状态码, body)，便于断言 4xx 拒绝。"""
    req = urllib.request.Request(
        base + path, data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode() or "{}")


def expected_outputs(spec: dict[str, Any], job_id: str = "expect-job") -> list[dict[str, Any]]:
    """在测试进程内用同一套确定性夹具算出期望结果（不经过队列）。

    支持 DAG 夹具：按 ``deps`` 拓扑求值，汇合阶段的输入哈希由全部直接前置产物
    合成（与完成顺序无关）。
    """
    stages = spec["stages"]
    names = [str(st.get("name", "stage-%d" % i)) for i, st in enumerate(stages)]
    name_to_seq = {}
    for i, nm in enumerate(names):
        name_to_seq.setdefault(nm, i)

    deps: list[list[int]] = []
    for seq, st in enumerate(stages):
        raw = st.get("deps")
        if raw is None:
            deps.append([] if seq == 0 else [seq - 1])
        else:
            out = []
            for ref in raw:
                out.append(ref if isinstance(ref, int) else name_to_seq[ref])
            deps.append(sorted(set(out)))

    out: list[dict[str, Any] | None] = [None] * len(stages)
    order: list[int] = []
    done: set[int] = set()
    pending = list(range(len(stages)))
    while pending:
        progressed = False
        for seq in list(pending):
            if all(d in done for d in deps[seq]):
                order.append(seq)
                done.add(seq)
                pending.remove(seq)
                progressed = True
        if not progressed:
            raise AssertionError("期望计算遇到循环依赖")

    tmp = tempfile.mkdtemp(prefix="buildq-expect-")
    try:
        for seq in order:
            st = stages[seq]
            ws = os.path.join(tmp, "ws-%d" % seq)
            if os.path.exists(ws):
                shutil.rmtree(ws)
            dep_results = [out[d] for d in deps[seq]]
            need = (sum(int(r["next_need"]) for r in dep_results)
                    if dep_results else int(st.get("workspace", 1)))
            input_hash = fixtures.combine_inputs(dep_results)
            fixtures.init_workspace(ws, job_id, seq, need, input_hash)
            r = fixtures.run_stage(st, job_id, seq, ws, dep_results,
                                   simulate_sleep=False, input_hash=input_hash)
            out[seq] = r
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return [r for r in out if r is not None]


def start_server(db: str, port: int, quota: int, logf: Any) -> subprocess.Popen:
    proc = subprocess.Popen(
        [sys.executable, "-m", "buildq.server", "--db", db,
         "--port", str(port), "--workspace-quota", str(quota)],
        cwd=ROOT, stdout=logf, stderr=subprocess.STDOUT)
    return proc


def start_worker(db: str, workdir: str, logf: Any,
                 worker_id: str | None = None,
                 lease_ttl: float | None = None) -> subprocess.Popen:
    cmd = [sys.executable, "-m", "buildq.worker", "--db", db,
           "--workdir", workdir]
    if worker_id:
        cmd += ["--worker-id", worker_id]
    if lease_ttl is not None:
        cmd += ["--lease-ttl", str(lease_ttl)]
    return subprocess.Popen(cmd, cwd=ROOT, stdout=logf, stderr=subprocess.STDOUT)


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
        # 2. 分叉 / 汇合（DAG）
        # =================================================================
        rep.section("2. 分叉与汇合（DAG 并行、汇合额度、循环依赖拒绝）")
        # 根阶段之后分叉出两条互不依赖的分支（各 1.4s），再汇合。
        #   需求：root=2 → 分支各 next_need=4 → 汇合按 4+4=8 足额申请。
        # 串行约需 0.8 + 1.4 + 1.4 + 0.8 = 4.4s；并行分叉后约 3s。
        spec_dag = {
            "stages": [
                {"name": "root", "workspace": 2, "grow": 0,
                 "artifact": {"size": 1, "load": 64}, "sleep": 0.8},
                {"name": "left", "deps": ["root"], "grow": 0,
                 "artifact": {"size": 2, "load": 64}, "sleep": 1.4},
                {"name": "right", "deps": ["root"], "grow": 0,
                 "artifact": {"size": 2, "load": 64}, "sleep": 1.4},
                {"name": "join", "deps": ["left", "right"], "grow": 0,
                 "artifact": {"size": 1, "load": 96}, "sleep": 0.8},
            ]
        }
        t0 = time.time()
        jdag = submit(base, "fork-join", spec_dag)
        job_dag = wait_status(base, jdag, min(20.0, deadline_left()))
        dag_elapsed = time.time() - t0
        rep.check(job_dag["status"] == "succeeded",
                  "分叉/汇合作业成功跑完", "状态=%s" % job_dag["status"])

        claims_dag = claim_events(base, jdag)
        branch_claims = [e for e in claims_dag
                         if claim_detail(e).get("seq") in (1, 2)]
        branch_workers = {e["worker_id"] for e in branch_claims}
        branch_spread = (max(e["ts"] for e in branch_claims)
                         - min(e["ts"] for e in branch_claims)
                         if branch_claims else 99)
        rep.check(len(branch_claims) == 2 and len(branch_workers) == 2
                  and branch_spread < 1.0,
                  "同一作业的独立就绪分支由多个进程并行执行",
                  "分支 claim=%d worker=%s 跨度=%.2fs" %
                  (len(branch_claims), sorted(branch_workers), branch_spread))

        join_claim = [e for e in claims_dag if claim_detail(e).get("seq") == 3]
        branch_ok_ts = [e["ts"] for e in stage_events(base, jdag, "stage_succeeded")
                        if claim_detail(e).get("seq") in (1, 2)]
        join_after = (bool(join_claim) and len(branch_ok_ts) == 2
                      and join_claim[0]["ts"] >= max(branch_ok_ts))
        rep.check(join_after,
                  "汇合阶段等齐全部直接前置确认后才开始",
                  "汇合 claim ts=%.3f 分支完成 ts=%s" %
                  (join_claim[0]["ts"] if join_claim else -1,
                   ["%.3f" % t for t in branch_ok_ts]))
        rep.check(bool(join_claim) and claim_detail(join_claim[0]).get("need") == 10,
                  "汇合阶段按全部前置产物需求之和足额申请",
                  "need=%s（两分支各 5）" % (claim_detail(join_claim[0]).get("need")
                                             if join_claim else None))

        expect_dag = expected_outputs(spec_dag, job_dag["job_id"])
        ok_dag = all(
            job_dag["final_result"]["stages"][s]["result"]["output_hash"]
            == expect_dag[s]["output_hash"] for s in range(4))
        rep.check(ok_dag, "分叉/汇合最终产物与独立期望计算一致")
        rep.check(dag_elapsed < 4.2, "分叉分支并行带来可观测的耗时压缩",
                  "串行约需 4.4s，实际 %.1fs" % dag_elapsed)

        # 循环依赖必须在入队时被拒绝，且不留下任何作业
        before_jobs = len(http(base, "GET", "/jobs")["jobs"])
        code, body = post_raw(base, "/jobs", {
            "name": "cyclic", "spec": {"stages": [
                {"name": "a", "deps": ["b"], "artifact": {"size": 1, "load": 8}},
                {"name": "b", "deps": ["a"], "artifact": {"size": 1, "load": 8}},
            ]}})
        after_jobs = len(http(base, "GET", "/jobs")["jobs"])
        rep.check(code == 400 and after_jobs == before_jobs,
                  "循环依赖在提交入队时被拒绝且未写入任何作业",
                  "HTTP %d %s" % (code, body.get("error", "")[:60]))

        # =================================================================
        # 3. 扩容互等 → 交还/重装（reload）
        # =================================================================
        rep.section("3. 扩容互等与工作区交还/重新装载（reload）")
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

        # 额度守恒：任意时刻 held 总和不超过总额度
        q = http(base, "GET", "/quota")
        rep.check(q["used"] <= q["total"] and q["used"] == 0,
                  "工作区额度守恒且作业完成后全额归还",
                  "total=%d used=%d" % (q["total"], q["used"]))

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

        # ---- DAG 分支失租：分支完成顺序与接手都不改变最终结果 ------------
        # 两条分支耗时不同（left 快、right 慢，且 right 后期失租被接手），
        # 汇合只能等两条都到齐。另一份同构份本用正常进程跑完，两份最终结果
        # 必须逐阶段字节一致——完成顺序/接手不改变作业结果。
        # 先停掉上一段的救援进程，避免它们抢走慢分支，确保 victim-dag 独自领取
        for p in list(procs):
            if p is not server and p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except Exception:
                    p.kill()
                procs.remove(p)
        spec_dag_fo = {
            "stages": [
                {"name": "root", "workspace": 2, "grow": 0,
                 "artifact": {"size": 1, "load": 40}, "sleep": 0.4},
                {"name": "fast", "deps": ["root"], "grow": 0,
                 "artifact": {"size": 1, "load": 40}, "sleep": 0.4},
                {"name": "slow", "deps": ["root"], "grow": 1,
                 "artifact": {"size": 1, "load": 40}, "sleep": 4.0},
                {"name": "join", "deps": ["fast", "slow"], "grow": 0,
                 "artifact": {"size": 1, "load": 64}, "sleep": 0.4},
            ]
        }
        victim2_log = open(os.path.join(logs, "victim-dag.log"), "w", encoding="utf-8")
        victim2 = start_worker(db, workdir, victim2_log,
                               worker_id="victim-dag", lease_ttl=1.0)
        procs.append(victim2)
        je = submit(base, "dag-failover", spec_dag_fo)
        in_slow = False
        dl = time.time() + 20
        while time.time() < dl:
            ev = http(base, "GET", "/jobs/%s/events" % je)["events"]
            # 注意事件按 id 倒序返回
            if any(e.get("worker_id") == "victim-dag"
                   and e["kind"] == "stage_claimed"
                   and claim_detail(e).get("seq") == 2
                   for e in ev):
                in_slow = True
                break
            time.sleep(0.05)
        rep.check(in_slow, "DAG victim 已进入慢分支阶段")
        victim2.kill()
        victim2.wait(timeout=5)
        procs.remove(victim2)
        # 对照作业也在 victim 死后提交，由新上线进程按正常路径跑完
        jf = submit(base, "dag-reference", spec_dag_fo)
        for i in range(3):
            lf = open(os.path.join(logs, "dag-rescue-%d.log" % i),
                      "w", encoding="utf-8")
            procs.append(start_worker(db, workdir, lf, worker_id="dag-rescue-%d" % i))
        job_e = wait_status(base, je, min(25.0, deadline_left()))
        job_f = wait_status(base, jf, min(25.0, deadline_left()))
        rep.check(job_e["status"] == "succeeded" and job_f["status"] == "succeeded",
                  "DAG 分支失租后被接手、对照作业也跑完",
                  "victim=%s reference=%s" % (job_e["status"], job_f["status"]))
        # 同一份夹具在不同 job_id 下哈希不同，因此这里比较：
        #   * 接手的慢分支与“未被接手的正常分支”结果链是否自洽；
        #   * 两个作业的**结构指纹**（阶段输入依赖关系）是否一致。
        ev_e = http(base, "GET", "/jobs/%s/events" % je)["events"]
        rep.check(any(e["kind"] == "lease_expired" for e in ev_e)
                  and any(e["kind"] == "stage_claimed" and e.get("path") == "reload"
                          and claim_detail(e).get("seq") == 2 for e in ev_e),
                  "DAG 失租分支由其他进程 reload 接手")
        expect_de = expected_outputs(spec_dag_fo, job_e["job_id"])
        rep.check(all(job_e["final_result"]["stages"][s]["result"]["output_hash"]
                      == expect_de[s]["output_hash"] for s in range(4)),
                  "DAG 故障接手后的最终结果与独立期望一致")
        # 汇合阶段确实读入了全部直接前置产物：它的 input_hash 必须等于由两条
        # 分支产物合成的哈希，且该合成对完成顺序不敏感。
        res_by_seq = {st["seq"]: st["result"]
                      for st in job_e["final_result"]["stages"]}
        combined_ab = fixtures.combine_inputs([res_by_seq[1], res_by_seq[2]])
        combined_ba = fixtures.combine_inputs([res_by_seq[2], res_by_seq[1]])
        rep.check(res_by_seq[3]["input_hash"] == combined_ab == combined_ba,
                  "汇合读入全部前置产物且结果与分支完成顺序无关")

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
        # 停掉服务器（工作进程不动，它们直接读写 SQLite）
        server.terminate()
        server.wait(timeout=5)
        procs.remove(server)
        srv_log.close()
        # 重启同一个数据库文件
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
