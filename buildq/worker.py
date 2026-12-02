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
* 产物在**数据库确认之前**就以“临时文件 + 原子改名”发布到持久 artifacts 目录，
  因此“确认后立即被 SIGKILL”也不会让接手方读不到产物；未确认阶段的预置产物
  与该阶段重跑互不冲突（重跑会用同一确定性内容覆盖）。
* 每次发布都带 fencing 纪元标记并先做只读租约校验：旧进程恢复后的迟到写入
  既过不了数据库校验，也不能覆盖已确认产物（fencing 只增不减）。

仅用于测试的环境变量（正常部署不设置）::

    BUILDQ_PAUSE_BEFORE_COMMIT_SEQ=<阶段序号>   该阶段确认前阻塞等待 SIGKILL
    BUILDQ_PAUSE_AFTER_COMMIT_SEQ=<阶段序号>    该阶段确认+发布后阻塞等待 SIGKILL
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

    # -- 测试断点（仅在显式设置环境变量时生效） ------------------------------

    def _maybe_pause(self, claim: dict[str, Any], when: str) -> None:
        """测试用确定性断点：在指定阶段的确认前/后阻塞，等待外部 SIGKILL。

        * BEFORE：阶段仍在 running，阻塞期间持续校验租约，租约失效即退出
          （模拟失约旧进程放弃写入）；
        * AFTER：阶段已确认，绑定租约在数据库语义上不再是 running，因此这里
          只等外部停止信号或超时，不再做 running 校验——本进程仍持有该作业的
          存续租约，测试靠 SIGKILL 制造“确认后猝死”。
        生产环境不设置这些环境变量时本函数立即返回。
        """
        env_key = "BUILDQ_PAUSE_%s_COMMIT_SEQ" % when
        raw = os.environ.get(env_key)
        if raw is None or int(raw) != claim["seq"]:
            return
        dbmod.log_event(
            self.conn, "test_pause_%s_commit" % when.lower(),
            job_id=claim["job_id"], stage_id=claim["stage_id"],
            worker_id=self.worker_id, detail={"seq": claim["seq"]})
        self.conn.commit()
        # 最长阻塞 120s；正常情况下测试会在数秒内 SIGKILL 本进程
        deadline = time.time() + 120.0
        while time.time() < deadline and not self._stop.is_set():
            if when == "BEFORE" and not self.sched.lease_check(
                    claim["job_id"], claim["stage_id"],
                    claim["token"], claim["fencing"]):
                return
            time.sleep(0.05)

    # -- 工作区管理 ----------------------------------------------------------

    def _ws_dir(self, job_id: str) -> str:
        return os.path.join(self.jobs_root, job_id, "ws")

    def _artifact_dir(self, job_id: str, seq: int) -> str:
        return os.path.join(self.art_root, job_id, str(seq))

    @staticmethod
    def _sweep_tmp(directory: str, base: str) -> None:
        """清理原子发布残留的 ``<base>.tmp-*``（发布中途被杀才会留下）。"""
        prefix = base + ".tmp-"
        try:
            for name in os.listdir(directory):
                if name.startswith(prefix):
                    try:
                        os.unlink(os.path.join(directory, name))
                    except FileNotFoundError:
                        pass
        except FileNotFoundError:
            pass

    def _atomic_publish(self, src: str, dst: str) -> None:
        """同目录临时文件 + os.replace 原子落盘，绝不先删除目标。

        这样进程在任何时刻被杀，目标文件要么是旧的完整内容、要么是新的完整
        内容，接手方不会读到半个文件；陈旧临时文件随后被清扫，不会混进
        工作区哈希。
        """
        directory, base = os.path.dirname(dst), os.path.basename(dst)
        tmp = os.path.join(directory, "%s.tmp-%s" % (base, uuid.uuid4().hex[:8]))
        shutil.copy2(src, tmp)
        os.replace(tmp, dst)
        self._sweep_tmp(directory, base)

    def _atomic_publish_bytes(self, data: bytes, dst: str) -> None:
        directory, base = os.path.dirname(dst), os.path.basename(dst)
        tmp = os.path.join(directory, "%s.tmp-%s" % (base, uuid.uuid4().hex[:8]))
        with open(tmp, "wb") as fh:
            fh.write(data)
        os.replace(tmp, dst)
        self._sweep_tmp(directory, base)

    def _publish_artifact(self, job_id: str, seq: int, ws_dir: str,
                          claim: dict[str, Any]) -> bool:
        """把阶段构件发布为持久产物快照（确认前调用）。

        返回 False 表示租约已失效或产物已被更高 fencing 的接手方确认，
        调用方必须放弃本次运行，绝不能再触碰已确认产物。
        """
        # 数据库之外的副作用前再校验一次租约：迟到写入在此被拦下
        if not self.sched.lease_check(
                job_id, claim["stage_id"], claim["token"], claim["fencing"]):
            dbmod.log_event(
                self.conn, "artifact_write_rejected", job_id=job_id,
                worker_id=self.worker_id,
                detail={"seq": seq, "reason": "lease_invalid",
                        "stale_fencing": claim["fencing"]})
            self.conn.commit()
            return False
        dst = self._artifact_dir(job_id, seq)
        os.makedirs(dst, exist_ok=True)
        fence_file = os.path.join(dst, "fencing")
        if os.path.exists(fence_file):
            with open(fence_file, "r", encoding="utf-8") as fh:
                old_fence = int(fh.read().strip() or "0")
            # fencing 纪元只增不减：同一次尝试（相等）允许幂等重发，
            # 更小的纪元（失约旧进程的迟到写入）一律拒绝。
            if old_fence > claim["fencing"]:
                dbmod.log_event(
                    self.conn, "artifact_write_rejected", job_id=job_id,
                    worker_id=self.worker_id,
                    detail={"seq": seq, "reason": "fencing_regressed",
                            "stale_fencing": claim["fencing"],
                            "confirmed_fencing": old_fence})
                self.conn.commit()
                return False
        self._atomic_publish(os.path.join(ws_dir, fixtures.ARTIFACT_FILE),
                             os.path.join(dst, fixtures.ARTIFACT_FILE))
        self._atomic_publish(os.path.join(ws_dir, fixtures.MANIFEST_FILE),
                             os.path.join(dst, fixtures.MANIFEST_FILE))
        # fencing 标记最后发布：前两个构件就位后纪元才生效
        self._atomic_publish_bytes(
            str(claim["fencing"]).encode(), fence_file)
        return True

    @staticmethod
    def _atomic_publish_bytes(data: bytes, dst: str) -> None:
        tmp = "%s.tmp-%s" % (dst, uuid.uuid4().hex[:8])
        with open(tmp, "wb") as fh:
            fh.write(data)
        os.replace(tmp, dst)

    def _rebuild_workspace(self, job_id: str, seq: int, need: int,
                           prev_result: Optional[dict[str, Any]],
                           chain: Optional[list[dict[str, Any]]] = None) -> str:
        """按已确认的阶段产物重建工作区（fresh / reload 共用）。

        seq>0 时每个前置阶段的产物目录都必须已持久存在——它们对应数据库里
        已确认的阶段；缺失即属环境损坏，直接报错而不是静默跳过（静默跳过会
        让“实际装载已确认产物”的保证失真）。
        """
        ws = self._ws_dir(job_id)
        if os.path.exists(ws):
            shutil.rmtree(ws)
        input_hash = prev_result["output_hash"] if prev_result else "empty"
        fixtures.init_workspace(ws, job_id, seq, need, input_hash,
                                chain=list(chain or []),
                                prev_result=prev_result)
        self._populate_chain(job_id, seq, ws)
        return ws

    def _populate_chain(self, job_id: str, seq: int, ws: str) -> None:
        """把此前所有已确认阶段的工作区状态完整放进当前工作区。

        reuse 与 reload 两条路径都经过本方法：reload 重建出的是全新空目录，
        因此这里把历史产物链与上一阶段结束时工作区里的构件（``artifact.bin``）
        恢复出来，使两条路径在本阶段运行**之前**的文件树逐字节一致。

        注意**不**回拷 ``manifest.json``：它是当前阶段的运行时清单，由
        :func:`buildq.fixtures.run_stage` 重新生成；快照里存的 manifest 是
        上一阶段的输入侧状态，恢复它反而会让两条路径的 ``workspace_hash``
        分叉。``workspace.json`` 的初始状态由 :func:`init_workspace` 对齐。
        """
        if seq > 0:
            for prior in range(seq):
                art_dir = self._artifact_dir(job_id, prior)
                art = os.path.join(art_dir, fixtures.ARTIFACT_FILE)
                if not os.path.isfile(art):
                    raise FileNotFoundError(
                        "阶段 %d 已确认但产物缺失，无法装载已确认产物: %s"
                        % (prior, art))
                # 历史产物链（每阶段一个稳定文件名）
                chain_dst = os.path.join(ws, "artifact-stage-%d.bin" % prior)
                if not os.path.exists(chain_dst):
                    shutil.copy2(art, chain_dst)
                # 最近一个前置阶段的工作区构件：reuse 工作区里本就保留着，
                # reload 必须从持久产物目录恢复，才能与 reuse 的文件树对齐
                if prior == seq - 1:
                    prev_art = os.path.join(ws, fixtures.ARTIFACT_FILE)
                    if not os.path.exists(prev_art):
                        shutil.copy2(art, prev_art)
        # 清扫工作区里原子发布的临时残留（发布源在工作区时可能产生）
        for name in list(os.listdir(ws)):
            if ".tmp-" in name:
                try:
                    os.unlink(os.path.join(ws, name))
                except FileNotFoundError:
                    pass

    def _ensure_chain_in_ws(self, job_id: str, seq: int, ws: str) -> None:
        """reuse 路径专用：沿用的工作区补齐历史产物链并清扫发布残留。"""
        self._populate_chain(job_id, seq, ws)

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
            # reload 重建时把已确认链条完整带回工作区清单，使两条路径的
            # workspace.json / manifest.json 与一路 reuse 下来时逐字节一致
            chain = [
                {"seq": s["seq"],
                 "output_hash": json.loads(s["result_json"])["output_hash"]}
                for s in stages[:seq] if s["result_json"]
            ]

            if path == dbmod.PATH_REUSE:
                ws = self._ws_dir(job_id)
                if not os.path.isdir(ws):  # 防御：本地工作区意外丢失 → 退化为 reload
                    path = dbmod.PATH_RELOAD
                    ws = self._rebuild_workspace(
                        job_id, seq, need, prev_result, chain)
                else:
                    # 沿用的工作区也要补齐历史产物链，与 reload 的文件树对齐
                    self._ensure_chain_in_ws(job_id, seq, ws)
            else:
                ws = self._rebuild_workspace(
                    job_id, seq, need, prev_result, chain)

            # 登记实际装载（仅有效租约持有者可写配额归属）
            if not self.sched.mark_loaded(job_id, claim["token"], need):
                dbmod.log_event(self.conn, "lease_lost_before_load", job_id=job_id,
                                stage_id=stage_id, worker_id=self.worker_id)
                return
            self._start_heartbeat(claim)

            # 断点 A：确认前挂起（测试用）。此刻阶段仍在 running、无已确认结果，
            # 被杀后接手方应从最近确认点重跑同一阶段。
            self._maybe_pause(claim, "BEFORE")

            result = fixtures.run_stage(
                claim["spec"], job_id, seq, ws, prev_result)

            if self._hb_lost.is_set():
                # 执行期间租约已失效（可能已被其他进程接管），绝不写入进度
                dbmod.log_event(self.conn, "lease_lost_during_run", job_id=job_id,
                                stage_id=stage_id, worker_id=self.worker_id,
                                detail={"intended_output": result["output_hash"]})
                return
            # 先持久发布产物，再做数据库确认：确认成功后即使立刻被 SIGKILL，
            # 接手方也能实际装载到该已确认产物；发布本身受租约+fencing 保护。
            if not self._publish_artifact(job_id, seq, ws, claim):
                dbmod.log_event(self.conn, "lease_lost_before_publish",
                                job_id=job_id, stage_id=stage_id,
                                worker_id=self.worker_id)
                return
            ok = self.sched.complete_stage(
                job_id, stage_id, claim["token"], claim["fencing"],
                result, self.worker_id)
            if not ok:
                dbmod.log_event(self.conn, "lease_lost_before_commit", job_id=job_id,
                                stage_id=stage_id, worker_id=self.worker_id,
                                detail={"intended_output": result["output_hash"]})
                return
            # 断点 B：确认并发布之后挂起（测试用）。此刻产物与确认点都已落盘，
            # 被杀后接手方必须保留本阶段、reload 装载本阶段产物后跑下一阶段。
            self._maybe_pause(claim, "AFTER")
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
