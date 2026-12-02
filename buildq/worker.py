"""工作进程：从队列领取阶段、维护工作区、执行夹具并确认结果。

工作区目录布局（``--workdir`` 之下）::

    workdir/
      jobs/<job_id>/ws/            当前工作区（与路径无关的确定性视图）
        workspace.json/manifest.json  完整链条清单（两文件同内容）
        artifact.bin                  当前阶段构件（硬链接到 canonical 存储）
        artifacts/stage-<seq>.bin     链条上各阶段构件（硬链接，不复制正文）
      artifacts/<job_id>/<seq>/
        artifact.bin                  每阶段构件正文的唯一 canonical 副本

关键规则
--------

* 每个阶段的构件正文由夹具**流式生成并直接原子发布**到
  ``artifacts/<job_id>/<seq>/artifact.bin``（临时文件 + fsync + rename），
  发布发生在队列确认之前；确认后不再做任何复制/快照，正常执行时每阶段正文
  只写一份。reload 重建工作区时只用硬链接沿用已确认构件，不重复写正文。
* 无论 reuse 还是 reload，夹具都流式读取**直接前一阶段**确认的
  ``artifacts/<job_id>/<seq-1>/artifact.bin``；当前阶段只写自己的序号路径，
  不会改动前一阶段文件。
* 只有持有当前有效租约才能 ``complete_stage`` / ``heartbeat`` / 改变配额归属，
  调度器侧用 token + fencing 双重校验，过期后旧进程的所有写入都会被拒绝。
* 租约超时后进程不会崩溃，但下次心跳/确认会收到 False，随即安全放弃该阶段；
  其他进程从队列里已确认的阶段结果接手（reload 路径）。
* ``reuse``：同一进程完成上一阶段后工作区视图原样延续，直接进入下一阶段；
  ``reload``：工作区曾被交还（死锁解除）或原进程失约，按已确认构件重建视图。
* 测试钩子 ``BUILDQ_SELF_KILL_AFTER_CONFIRM=<seq>``：worker 在确认完指定
  阶段（确认事务已提交、构件已发布）后立即对自己发 SIGKILL，用于验证
  “确认后进程立即强杀，另一进程仍能读到构件并从下一阶段继续”。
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

# 测试钩子：确认完指定 seq 的阶段后立即 SIGKILL 自身（端到端持久性验证用）。
CRASH_AFTER_CONFIRM_ENV = "BUILDQ_SELF_KILL_AFTER_CONFIRM"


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

    # -- 工作区与 canonical 构件存储 --------------------------------------

    def _ws_dir(self, job_id: str) -> str:
        return os.path.join(self.jobs_root, job_id, "ws")

    def _artifact_dir(self, job_id: str, seq: int) -> str:
        """某阶段构件正文的 canonical 目录（每阶段正文唯一一份）。"""
        return os.path.join(self.art_root, job_id, str(seq))

    def _artifact_file(self, job_id: str, seq: int) -> str:
        return os.path.join(self._artifact_dir(job_id, seq),
                            fixtures.ARTIFACT_FILE)

    def _prepare_workspace(self, job_id: str, seq: int, need: int,
                           prev_result: Optional[dict[str, Any]]) -> str:
        """（重新）装载一个干净工作区视图骨架（fresh / reload 共用）。

        构件正文不在此复制：随后 ``fixtures.run_stage`` 会把链条上的 canonical
        构件以硬链接呈现进工作区。
        """
        ws = self._ws_dir(job_id)
        if os.path.exists(ws):
            shutil.rmtree(ws)
        input_hash = prev_result["output_hash"] if prev_result else "empty"
        fixtures.init_workspace(ws, job_id, seq, need, input_hash)
        return ws

    def _maybe_crash_after_confirm(self, seq: int) -> None:
        """测试钩子：确认提交后立即 SIGKILL，模拟“确认后进程被强杀”。"""
        target = os.environ.get(CRASH_AFTER_CONFIRM_ENV)
        if target is not None and int(target) == int(seq):
            os.kill(os.getpid(), signal.SIGKILL)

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
        meter = fixtures.WriteMeter()
        try:
            stages = self.sched.list_stages(job_id)
            prev_result = None
            # 链条上所有已确认阶段的结果 + canonical 构件路径，用于构造
            # 与 reuse/reload 无关的确定性工作区视图。
            chain: list[dict[str, Any]] = []
            for row in stages:
                if row["seq"] < seq and row["result_json"]:
                    confirmed = json.loads(row["result_json"])
                    chain.append({
                        "seq": row["seq"],
                        "output_hash": confirmed["output_hash"],
                        "artifact_path": self._artifact_file(job_id, row["seq"]),
                    })
            if seq > 0:
                prev_row = stages[seq - 1]
                prev_result = json.loads(prev_row["result_json"])

            if path == dbmod.PATH_REUSE:
                ws = self._ws_dir(job_id)
                if not os.path.isdir(ws):  # 防御：本地工作区意外丢失 → 退化为重建
                    path = dbmod.PATH_RELOAD
                    ws = self._prepare_workspace(job_id, seq, need, prev_result)
            else:
                ws = self._prepare_workspace(job_id, seq, need, prev_result)

            # 登记实际装载（仅有效租约持有者可写配额归属）
            if not self.sched.mark_loaded(job_id, claim["token"], need):
                dbmod.log_event(self.conn, "lease_lost_before_load", job_id=job_id,
                                stage_id=stage_id, worker_id=self.worker_id)
                self.conn.commit()
                return
            self._start_heartbeat(claim)

            # 当前阶段正文的 canonical 路径（每阶段唯一一份，确认前原子发布）；
            # 直接前一阶段的确认构件路径（夹具只读取它，不改动它）。
            out_path = self._artifact_file(job_id, seq)
            prev_path = (self._artifact_file(job_id, seq - 1)
                         if seq > 0 else None)

            result = fixtures.run_stage(
                claim["spec"], job_id, seq, ws, prev_result,
                simulate_sleep=True,
                artifact_path=out_path,
                prev_artifact_path=prev_path,
                chain=chain,
                meter=meter,
            )

            if self._hb_lost.is_set():
                # 执行期间租约已失效（可能已被其他进程接管），绝不写入进度
                dbmod.log_event(self.conn, "lease_lost_during_run", job_id=job_id,
                                stage_id=stage_id, worker_id=self.worker_id,
                                detail={"intended_output": result["output_hash"]})
                self.conn.commit()
                return
            ok = self.sched.complete_stage(
                job_id, stage_id, claim["token"], claim["fencing"],
                result, self.worker_id)
            if not ok:
                dbmod.log_event(self.conn, "lease_lost_before_commit", job_id=job_id,
                                stage_id=stage_id, worker_id=self.worker_id,
                                detail={"intended_output": result["output_hash"]})
                self.conn.commit()
                return
            # 确认已提交、构件已在确认前原子发布：这里只记录正文写入计量，
            # 不再复制构件（旧实现的确认后快照拷贝已移除）。
            dbmod.log_event(
                self.conn, "artifact_body_written", job_id=job_id,
                stage_id=stage_id, worker_id=self.worker_id, path=claim["path"],
                detail={
                    "seq": seq,
                    "body_bytes": meter.body_bytes,
                    "write_calls": meter.write_calls,
                    "body_sha256": meter.body_sha256,
                    "prev_bytes_read": meter.prev_bytes,
                    "prev_sha256": meter.prev_sha256,
                    "artifact_path": out_path,
                })
            self.conn.commit()
            # 测试钩子：确认后立即被强杀（不做任何清理），验证跨进程持久化接手。
            self._maybe_crash_after_confirm(seq)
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
