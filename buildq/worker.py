"""工作进程：从队列领取阶段、维护工作区、执行夹具并确认结果。

工作区目录布局（``--workdir`` 之下）::

    workdir/
      jobs/<job_id>/ws/            当前工作区（reload 时整体重建）
      artifacts/<job_id>/<seq>/    每个已确认阶段的产物快照（重启后据此重建工作区）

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

# 环境变量：指向一个“阻塞门”文件。文件存在时，清理线程领取任务后会卡在物理
# 删除之前并持续心跳，用来在自验证里确定性地模拟“清理卡住”。
CLEANUP_GATE_ENV = "BUILDQ_CLEANUP_GATE"


class Worker:
    def __init__(self, db_path: str, workdir: str, worker_id: Optional[str] = None,
                 lease_ttl: float = dbmod.DEFAULT_LEASE_TTL,
                 cleanup_ttl: float = dbmod.DEFAULT_CLEANUP_TTL,
                 poll_interval: float = 0.2,
                 cleanup_gate: Optional[str] = None):
        self.worker_id = worker_id or ("worker-%s" % uuid.uuid4().hex[:8])
        self.db_path = db_path
        self.workdir = workdir
        self.jobs_root = os.path.join(workdir, "jobs")
        self.art_root = os.path.join(workdir, "artifacts")
        os.makedirs(self.jobs_root, exist_ok=True)
        os.makedirs(self.art_root, exist_ok=True)
        self.conn = dbmod.connect(db_path)
        self.sched = dbmod.Scheduler(self.conn, lease_ttl=lease_ttl,
                                     cleanup_ttl=cleanup_ttl)
        self.lease_ttl = lease_ttl
        self.cleanup_ttl = cleanup_ttl
        self.poll_interval = poll_interval
        # 未显式传入时回退到环境变量，便于自验证脚本制造“清理卡住”
        self.cleanup_gate = cleanup_gate or os.environ.get(CLEANUP_GATE_ENV)
        self._stop = threading.Event()
        self._hb_stop = threading.Event()
        self._hb_lost = threading.Event()
        self._hb_thread: Optional[threading.Thread] = None
        self._cleaner_thread: Optional[threading.Thread] = None
        self._cur: Optional[dict[str, Any]] = None

    # -- 信号与生命周期 ------------------------------------------------------

    def request_stop(self, *_args: Any) -> None:
        self._stop.set()

    def run(self) -> None:
        signal.signal(signal.SIGTERM, self.request_stop)
        signal.signal(signal.SIGINT, self.request_stop)
        dbmod.log_event(self.conn, "worker_started", worker_id=self.worker_id)
        self.conn.commit()
        # 清理线程使用独立连接（sqlite3 连接不能跨线程共享）
        self._cleaner_thread = threading.Thread(
            target=self._cleaner_loop, name="cleaner-%s" % self.worker_id,
            daemon=True)
        self._cleaner_thread.start()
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
        self._cleaner_thread.join(timeout=5)
        dbmod.log_event(self.conn, "worker_stopped", worker_id=self.worker_id)
        self.conn.commit()
        self.conn.close()

    def _wait(self, seconds: float) -> None:
        self._stop.wait(seconds)

    # -- 工作区清理（物理删除完成才归还额度） --------------------------------

    def _cleaner_loop(self) -> None:
        """持续领取并执行清理任务；每个任务带独立租约，失约后可被他人接续。"""
        conn = dbmod.connect(self.db_path)
        sched = dbmod.Scheduler(conn, lease_ttl=self.lease_ttl,
                                cleanup_ttl=self.cleanup_ttl)
        try:
            while not self._stop.is_set():
                try:
                    task = sched.claim_cleanup(self.worker_id)
                    if task is None:
                        if self._stop.wait(self.poll_interval):
                            break
                        continue
                    self._run_cleanup(conn, sched, task)
                except Exception as exc:  # 清理中的瞬时错误：退避后继续，任务不会丢
                    dbmod.log_event(conn, "cleanup_error",
                                    worker_id=self.worker_id,
                                    detail={"error": repr(exc)})
                    conn.commit()
                    if self._stop.wait(self.poll_interval * 5):
                        break
        finally:
            conn.close()

    def _run_cleanup(self, conn, sched: dbmod.Scheduler,
                     task: dict[str, Any]) -> None:
        cleanup_id, token = task["cleanup_id"], task["token"]
        job_id = task["job_id"]
        hb = threading.Event()

        def heartbeat_loop() -> None:
            # 清理可能很慢（甚至被阻塞门卡住）：持续续租，避免被误判失约
            interval = max(0.2, self.cleanup_ttl / 3.0)
            while not hb.wait(interval):
                if not sched.heartbeat_cleanup(cleanup_id, token):
                    return

        t = threading.Thread(target=heartbeat_loop,
                             name="cleanup-hb-%s" % cleanup_id[-6:], daemon=True)
        t.start()
        try:
            ws = self._ws_dir(job_id)
            # 阻塞门：确定性模拟“清理卡住”。门文件存在期间任务保持 running、
            # 心跳不断、额度持续占用；进程被强杀后由重启队列的其他进程接续。
            if self.cleanup_gate:
                while (not self._stop.is_set()
                       and os.path.exists(self.cleanup_gate)):
                    self._stop.wait(0.1)
                if self._stop.is_set():
                    return  # 优雅退出：租约留给其他进程接续
            if os.path.exists(ws):
                shutil.rmtree(ws)
            # 物理清理完成：一次性归还额度（重复/迟到调用会被调度器拒绝）
            if sched.complete_cleanup(cleanup_id, token, self.worker_id):
                return
            dbmod.log_event(conn, "cleanup_complete_rejected", job_id=job_id,
                            worker_id=self.worker_id,
                            detail={"cleanup_id": cleanup_id})
        finally:
            hb.set()
            t.join(timeout=2.0)

    # -- 工作区管理 ----------------------------------------------------------

    def _ws_dir(self, job_id: str) -> str:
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
                           prev_result: Optional[dict[str, Any]]) -> str:
        """按已确认的阶段产物重建工作区（fresh / reload 共用）。"""
        ws = self._ws_dir(job_id)
        if os.path.exists(ws):
            shutil.rmtree(ws)
        input_hash = prev_result["output_hash"] if prev_result else "empty"
        fixtures.init_workspace(ws, job_id, seq, need, input_hash)
        # 把之前所有阶段的产物链拷回工作区，保证 hash_dir 与历史连续
        if seq > 0:
            for prior in range(seq):
                src = self._artifact_dir(job_id, prior)
                if os.path.isdir(src):
                    shutil.copy2(
                        os.path.join(src, fixtures.ARTIFACT_FILE),
                        os.path.join(ws, "artifact-stage-%d.bin" % prior),
                    )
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
            prev_result = None
            if seq > 0:
                prev_row = stages[seq - 1]
                prev_result = json.loads(prev_row["result_json"])

            if path == dbmod.PATH_REUSE:
                ws = self._ws_dir(job_id)
                if not os.path.isdir(ws):  # 防御：本地工作区意外丢失 → 退化为 reload
                    path = dbmod.PATH_RELOAD
                    ws = self._rebuild_workspace(job_id, seq, need, prev_result)
            else:
                ws = self._rebuild_workspace(job_id, seq, need, prev_result)

            # 登记实际装载（仅有效租约持有者可写配额归属）
            if not self.sched.mark_loaded(job_id, claim["token"], need):
                dbmod.log_event(self.conn, "lease_lost_before_load", job_id=job_id,
                                stage_id=stage_id, worker_id=self.worker_id)
                return
            self._start_heartbeat(claim)

            result = fixtures.run_stage(
                claim["spec"], job_id, seq, ws, prev_result)

            if self._hb_lost.is_set():
                # 执行期间租约已失效（可能已被其他进程接管），绝不写入进度
                dbmod.log_event(self.conn, "lease_lost_during_run", job_id=job_id,
                                stage_id=stage_id, worker_id=self.worker_id,
                                detail={"intended_output": result["output_hash"]})
                return
            # 先把产物快照到持久 artifacts，再确认阶段：最终阶段确认后会立刻登记
            # 异步清理任务，必须保证快照先于工作区删除，reload 才能重建。
            self._snapshot_artifact(job_id, seq, ws)
            ok = self.sched.complete_stage(
                job_id, stage_id, claim["token"], claim["fencing"],
                result, self.worker_id)
            if not ok:
                dbmod.log_event(self.conn, "lease_lost_before_commit", job_id=job_id,
                                stage_id=stage_id, worker_id=self.worker_id,
                                detail={"intended_output": result["output_hash"]})
                return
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
    parser.add_argument("--cleanup-ttl", type=float,
                        default=dbmod.DEFAULT_CLEANUP_TTL,
                        help="清理任务租约秒数；失约后可被其他进程接续")
    parser.add_argument("--cleanup-gate", default=None,
                        help="阻塞门文件：存在时清理会卡在物理删除前（测试用），"
                             "也可用环境变量 %s" % CLEANUP_GATE_ENV)
    args = parser.parse_args(argv)

    worker = Worker(args.db, args.workdir, worker_id=args.worker_id,
                    lease_ttl=args.lease_ttl, cleanup_ttl=args.cleanup_ttl,
                    cleanup_gate=args.cleanup_gate)
    worker.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
