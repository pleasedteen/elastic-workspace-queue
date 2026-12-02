"""工作进程：从队列领取阶段、维护工作区、执行夹具并确认结果。

工作区目录布局（``--workdir`` 之下）::

    workdir/
      jobs/<job_id>/ws/            当前工作区（reload 时整体重建）
      artifacts/<job_id>/<seq>/    每个已确认阶段的产物快照（重启后据此重建工作区）

每个阶段使用**独立**的工作区目录（``jobs/<job_id>/ws-<seq>``），因此同一作业的
不同分支可以由不同进程并行装载、互不覆盖；汇合阶段按 ``deps`` 读入全部直接前置
的已确认产物。

关键规则
--------

* 只有持有当前有效租约才能 ``complete_stage`` / ``heartbeat`` / 改变配额归属，
  调度器侧用 token + fencing 双重校验，过期后旧进程的所有写入都会被拒绝。
* 租约超时后进程不会崩溃，但下次心跳/确认会收到 False，随即安全放弃该阶段；
  其他进程从队列里已确认的阶段结果接手（reload 路径）。
* ``reuse``：同一进程完成上一阶段后工作区原样保留，直接进入下一阶段；
  ``reload``：工作区曾被交还（死锁解除）或原进程失约，按已确认产物重建。
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import threading
import time
import uuid
from typing import Any, Optional

from . import db as dbmod
from . import fixtures


class Worker:
    def __init__(self, db_path: str, workdir: str, worker_id: Optional[str] = None,
                 lease_ttl: float = dbmod.DEFAULT_LEASE_TTL, poll_interval: float = 0.2):
        self.worker_id = worker_id or ("worker-%s" % uuid.uuid4().hex[:8])
        self.workdir = workdir
        self.jobs_root = os.path.join(workdir, "jobs")
        self.art_root = os.path.join(workdir, "artifacts")
        os.makedirs(self.jobs_root, exist_ok=True)
        os.makedirs(self.art_root, exist_ok=True)
        self.conn = dbmod.connect(db_path)
        self.sched = dbmod.Scheduler(self.conn, lease_ttl=lease_ttl)
        self.lease_ttl = lease_ttl
        self.poll_interval = poll_interval
        self._stop = threading.Event()
        self._hb_stop = threading.Event()
        self._hb_lost = threading.Event()
        self._hb_thread: Optional[threading.Thread] = None
        self._cur: Optional[dict[str, Any]] = None

    # -- 信号与生命周期 ------------------------------------------------------

    def request_stop(self, *_args: Any) -> None:
        self._stop.set()

    def run(self) -> None:
        signal.signal(signal.SIGTERM, self.request_stop)
        signal.signal(signal.SIGINT, self.request_stop)
        dbmod.log_event(self.conn, "worker_started", worker_id=self.worker_id)
        self.conn.commit()
        while not self._stop.is_set():
            try:
                self.sched.reap_expired_leases()  # 顺手回收过期租约
                claim = self.sched.claim_next_stage(self.worker_id)
            except Exception as exc:  # 数据库锁等瞬时错误：退避后继续
                dbmod.log_event(self.conn, "worker_error", worker_id=self.worker_id,
                                detail={"error": repr(exc)})
                self.conn.commit()
                self._wait(self.poll_interval * 5)
                continue
            if claim is None:
                self._wait(self.poll_interval)
                continue
            self._execute(claim)
        dbmod.log_event(self.conn, "worker_stopped", worker_id=self.worker_id)
        self.conn.commit()
        self.conn.close()

    def _wait(self, seconds: float) -> None:
        self._stop.wait(seconds)

    # -- 工作区管理 ----------------------------------------------------------

    def _ws_dir(self, job_id: str, seq: int) -> str:
        """每个阶段一个工作区，兄弟分支并行时互不覆盖。"""
        return os.path.join(self.jobs_root, job_id, "ws-%d" % seq)

    def _legacy_ws_dir(self, job_id: str) -> str:
        return os.path.join(self.jobs_root, job_id, "ws")

    def _artifact_dir(self, job_id: str, seq: int) -> str:
        return os.path.join(self.art_root, job_id, str(seq))

    def _snapshot_artifact(self, job_id: str, seq: int, ws_dir: str) -> None:
        """阶段确认后把构件快照到持久 artifacts 目录（供 reload 重建）。"""
        dst = self._artifact_dir(job_id, seq)
        if os.path.exists(dst):
            shutil.rmtree(dst)
        os.makedirs(dst, exist_ok=True)
        shutil.copy2(os.path.join(ws_dir, fixtures.ARTIFACT_FILE),
                     os.path.join(dst, fixtures.ARTIFACT_FILE))
        shutil.copy2(os.path.join(ws_dir, fixtures.MANIFEST_FILE),
                     os.path.join(dst, fixtures.MANIFEST_FILE))

    def _rebuild_workspace(self, job_id: str, seq: int, need: int,
                           dep_results: list[dict[str, Any]]) -> str:
        """按已确认的直接前置产物重建工作区（fresh / reload 共用）。

        * 汇合阶段：把**全部**直接前置的产物按稳定名字拷入工作区，内容与先后
          完成顺序无关；
        * 顺序阶段：把之前所有阶段的产物链拷回工作区，保证与历史连续。
        """
        ws = self._ws_dir(job_id, seq)
        if os.path.exists(ws):
            shutil.rmtree(ws)
        input_hash = fixtures.combine_inputs(dep_results)
        fixtures.init_workspace(ws, job_id, seq, need, input_hash)
        deps = sorted(int(r["seq"]) for r in dep_results)
        if deps:
            # 汇合：直接前置产物按稳定名字放好，哈希与完成顺序无关
            for d in deps:
                src = self._artifact_dir(job_id, d)
                if os.path.isdir(src):
                    shutil.copy2(
                        os.path.join(src, fixtures.ARTIFACT_FILE),
                        os.path.join(ws, "input-stage-%d.bin" % d),
                    )
        if seq > 0:
            # 顺序/链式阶段沿用旧布局：把此前的产物链拷回工作区
            for prior in range(seq):
                src = self._artifact_dir(job_id, prior)
                if os.path.isdir(src):
                    shutil.copy2(
                        os.path.join(src, fixtures.ARTIFACT_FILE),
                        os.path.join(ws, "artifact-stage-%d.bin" % prior),
                    )
        # 兼容旧版本遗留的单工作区目录（复用语义不变）
        legacy = self._legacy_ws_dir(job_id)
        if os.path.isdir(legacy):
            shutil.rmtree(legacy)
        return ws

    # -- 阶段执行 ------------------------------------------------------------

    def _start_heartbeat(self, claim: dict[str, Any]) -> None:
        self._hb_stop = threading.Event()
        self._hb_lost = threading.Event()

        def loop() -> None:
            interval = max(0.2, self.lease_ttl / 3.0)
            while not self._hb_stop.wait(interval):
                ok = self.sched.heartbeat(
                    claim["job_id"], claim["stage_id"],
                    claim["token"], claim["fencing"])
                if not ok:
                    # 租约已被接管或失效：标记丢失，主流程放弃当前阶段后继续接活
                    self._hb_lost.set()
                    return

        self._hb_thread = threading.Thread(
            target=loop, name="hb-%s" % claim["stage_id"][-6:], daemon=True)
        self._hb_thread.start()

    def _stop_heartbeat(self) -> None:
        self._hb_stop.set()
        if self._hb_thread is not None:
            self._hb_thread.join(timeout=2.0)
            self._hb_thread = None

    def _execute(self, claim: dict[str, Any]) -> None:
        self._cur = claim
        job_id, stage_id = claim["job_id"], claim["stage_id"]
        seq, need, path = claim["seq"], claim["need"], claim["path"]
        try:
            stages = self.sched.list_stages(job_id)
            by_seq = {st["seq"]: st for st in stages}
            dep_seqs = claim.get("deps") or self.sched.stage_deps(by_seq[seq])
            dep_results: list[dict[str, Any]] = []
            for d in dep_seqs:
                row = by_seq.get(d)
                if row is None or not row["result_json"]:
                    raise RuntimeError("前置阶段 %d 缺少已确认结果" % d)
                dep_results.append(json.loads(row["result_json"]))
            input_hash = fixtures.combine_inputs(dep_results)

            ws = self._ws_dir(job_id, seq)
            if path == dbmod.PATH_REUSE and len(dep_seqs) == 1:
                # 复用只对唯一直接前置成立：把前置阶段的工作区整体迁移到本阶段目录，
                # 后续阶段继续沿用（而不是留下空的 ws-<seq> 退化成 reload）。
                src = self._ws_dir(job_id, dep_seqs[0])
                if os.path.isdir(src):
                    if os.path.exists(ws):
                        shutil.rmtree(ws)
                    os.replace(src, ws)
                else:  # 本地工作区意外丢失 → 退化为 reload
                    path = dbmod.PATH_RELOAD
                    ws = self._rebuild_workspace(job_id, seq, need, dep_results)
            else:
                ws = self._rebuild_workspace(job_id, seq, need, dep_results)

            # 登记实际装载（仅有效租约持有者可写配额归属）
            if not self.sched.mark_loaded(job_id, claim["token"], need):
                dbmod.log_event(self.conn, "lease_lost_before_load", job_id=job_id,
                                stage_id=stage_id, worker_id=self.worker_id)
                return
            self._start_heartbeat(claim)

            result = fixtures.run_stage(
                claim["spec"], job_id, seq, ws, dep_results, input_hash=input_hash)

            if self._hb_lost.is_set():
                # 执行期间租约已失效（可能已被其他进程接管），绝不写入进度
                dbmod.log_event(self.conn, "lease_lost_during_run", job_id=job_id,
                                stage_id=stage_id, worker_id=self.worker_id,
                                detail={"intended_output": result["output_hash"]})
                return
            ok = self.sched.complete_stage(
                job_id, stage_id, claim["token"], claim["fencing"],
                result, self.worker_id)
            if not ok:
                dbmod.log_event(self.conn, "lease_lost_before_commit", job_id=job_id,
                                stage_id=stage_id, worker_id=self.worker_id,
                                detail={"intended_output": result["output_hash"]})
                return
            self._snapshot_artifact(job_id, seq, ws)
        except Exception as exc:
            dbmod.log_event(self.conn, "stage_exception", job_id=job_id,
                            stage_id=stage_id, worker_id=self.worker_id,
                            detail={"error": repr(exc)})
            self.conn.commit()
            try:
                self.sched.fail_stage(job_id, stage_id, claim["token"],
                                      claim["fencing"], repr(exc), self.worker_id)
            except Exception:
                pass
        finally:
            self._stop_heartbeat()
            self._cur = None


def main(argv: Optional[list[str]] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="buildq 工作进程")
    parser.add_argument("--db", required=True, help="SQLite 队列数据库路径")
    parser.add_argument("--workdir", required=True, help="工作区与产物根目录")
    parser.add_argument("--worker-id", default=None)
    parser.add_argument("--lease-ttl", type=float, default=dbmod.DEFAULT_LEASE_TTL)
    args = parser.parse_args(argv)

    worker = Worker(args.db, args.workdir, worker_id=args.worker_id,
                    lease_ttl=args.lease_ttl)
    worker.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
