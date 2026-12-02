"""工作进程（新访问边界版）：只通过 HTTP 网关领取/续租/回报/取构件。

本模块的 worker **不打开 SQLite，也不读取服务器或其他进程的目录**：

* 领取、心跳、装载登记、确认、失败回报都走网关 ``/worker/*`` 接口；
* 每个 worker 有自己的私有 ``--workdir``，已填好的工作区留在本地，
  同一租约链的下一阶段直接 ``reuse``；
* 需要 ``reload`` 时，只凭当前租约令牌从网关下载**该租约之前阶段**的
  已确认构件（``artifact.bin``），重建工作区后接续；
* 领取与确认携带客户端生成的 ``request_id``，网络/响应丢失时用**同一个
  request_id** 重试，网关返回首次结果且只生效一次（网关重启也一样）；
* 心跳或写入收到“租约失效”的确定拒绝后，立即放弃当前阶段，不做任何越权写入。

凭证
----

worker 用注册得到的 ``worker_id`` + ``secret`` 认证（``--cred-file`` 指向
``buildq.cli enroll-worker`` 写出的 0600 JSON，或 ``--worker-secret`` /
环境变量 ``BUILDQ_WORKER_SECRET``）。没有凭证时会尝试以给定/随机 worker_id
自动注册一个新身份。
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
from urllib import error as urlerror
from urllib import request as urlrequest

from . import db as dbmod
from . import fixtures

# 重试预算：覆盖一次网关重启（通常 1~2s）与瞬时网络错误。
CLAIM_RETRY_BUDGET = 20.0
WRITE_RETRY_BUDGET = 20.0
HEARTBEAT_RETRY_BUDGET = 2.0
GET_RETRY_BUDGET = 10.0


class ApiError(Exception):
    """网关返回的错误（带 HTTP 状态码与 code）。"""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message

    @property
    def lease_lost(self) -> bool:
        return self.status in (403, 409) and self.code.startswith("lease")


def enroll_worker(base_url: str, worker_id: str,
                  timeout: float = 15.0) -> dict[str, str]:
    """注册一个新 worker 身份，返回 {"worker_id", "secret"}。"""
    payload = json.dumps({"worker_id": worker_id}, sort_keys=True,
                         separators=(",", ":")).encode("utf-8")
    req = urlrequest.Request(
        base_url.rstrip("/") + "/worker/enroll", data=payload,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
        method="POST")
    with urlrequest.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


class WorkerClient:
    """``/worker/*`` 的 HTTP 客户端：认证头、租约令牌、幂等重试。"""

    def __init__(self, base_url: str, worker_id: str, secret: str,
                 timeout: float = 20.0):
        self.base = base_url.rstrip("/")
        self.worker_id = worker_id
        self.secret = secret
        self.timeout = timeout

    def _request(self, method: str, path: str, payload: Optional[dict[str, Any]] = None,
                 *, lease_token: Optional[str] = None,
                 fencing: Optional[int] = None,
                 expect_bytes: bool = False,
                 retry_budget: float = 10.0) -> Any:
        body: Optional[bytes] = None
        headers = {"Accept": "application/json",
                   "X-Worker-Id": self.worker_id,
                   "Authorization": "Bearer " + self.secret}
        if payload is not None:
            # 注意：body 在重试循环外序列化一次，保证重试是同一请求字节。
            body = json.dumps(payload, sort_keys=True,
                              separators=(",", ":")).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if lease_token:
            headers["X-Lease-Token"] = lease_token
        if fencing is not None:
            headers["X-Lease-Fencing"] = str(fencing)

        deadline = time.monotonic() + retry_budget
        attempt = 0
        while True:
            attempt += 1
            req = urlrequest.Request(self.base + path, data=body,
                                     headers=headers, method=method)
            try:
                with urlrequest.urlopen(req, timeout=self.timeout) as resp:
                    raw = resp.read()
                    if expect_bytes:
                        return raw
                    return json.loads(raw.decode("utf-8"))
            except urlerror.HTTPError as exc:
                raw = exc.read().decode("utf-8", "replace")
                try:
                    err = json.loads(raw)
                except (json.JSONDecodeError, ValueError):
                    err = {"error": raw or exc.reason, "code": "http_error"}
                code = str(err.get("code", "http_error"))
                # 仅对可重试的服务端/限流错误重试；4xx 是确定的业务/鉴权结果。
                retryable = exc.code in (429, 500, 502, 503, 504)
                if retryable and time.monotonic() < deadline:
                    time.sleep(min(0.5, 0.1 * (2 ** min(attempt, 4))))
                    continue
                raise ApiError(exc.code, code, str(err.get("error", raw))) from exc
            except (urlerror.URLError, OSError, TimeoutError) as exc:
                if time.monotonic() < deadline:
                    time.sleep(min(0.5, 0.1 * (2 ** min(attempt, 4))))
                    continue
                raise ApiError(503, "transport_error", repr(exc)) from exc

    # -- 业务端点 -----------------------------------------------------------

    def claim(self, request_id: str) -> Optional[dict[str, Any]]:
        out = self._request("POST", "/worker/claims",
                            {"request_id": request_id},
                            retry_budget=CLAIM_RETRY_BUDGET)
        return out.get("claim")

    def heartbeat(self, stage_id: str, token: str, fencing: int) -> dict[str, Any]:
        return self._request(
            "POST", "/worker/leases/%s/heartbeat" % stage_id,
            {"fencing": fencing}, lease_token=token, fencing=fencing,
            retry_budget=HEARTBEAT_RETRY_BUDGET)

    def report_loaded(self, stage_id: str, token: str, fencing: int,
                      loaded: int, request_id: str) -> dict[str, Any]:
        return self._request(
            "POST", "/worker/leases/%s/loaded" % stage_id,
            {"request_id": request_id, "fencing": fencing, "loaded": loaded},
            lease_token=token, fencing=fencing, retry_budget=WRITE_RETRY_BUDGET)

    def complete_stage(self, stage_id: str, token: str, fencing: int,
                       result: dict[str, Any], artifact: bytes,
                       manifest: Optional[bytes], request_id: str) -> dict[str, Any]:
        import base64
        payload: dict[str, Any] = {
            "request_id": request_id,
            "fencing": fencing,
            "result": result,
            "artifact_b64": base64.b64encode(artifact).decode("ascii"),
        }
        if manifest is not None:
            payload["manifest_b64"] = base64.b64encode(manifest).decode("ascii")
        return self._request(
            "POST", "/worker/leases/%s/complete" % stage_id, payload,
            lease_token=token, fencing=fencing, retry_budget=WRITE_RETRY_BUDGET)

    def fail_stage(self, stage_id: str, token: str, fencing: int,
                   error: str, request_id: str) -> dict[str, Any]:
        return self._request(
            "POST", "/worker/leases/%s/fail" % stage_id,
            {"request_id": request_id, "fencing": fencing, "error": error},
            lease_token=token, fencing=fencing, retry_budget=WRITE_RETRY_BUDGET)

    def fetch_artifact(self, stage_id: str, token: str, seq: int,
                       name: str = fixtures.ARTIFACT_FILE) -> bytes:
        return self._request(
            "GET",
            "/worker/leases/%s/artifacts/%d/%s" % (stage_id, seq, name),
            lease_token=token, expect_bytes=True,
            retry_budget=GET_RETRY_BUDGET)


class Worker:
    """轮询网关、在私有工作区执行夹具阶段的工作进程。"""

    def __init__(self, server: str, workdir: str, worker_id: str, secret: str,
                 lease_ttl_override: Optional[float] = None,
                 poll_interval: float = 0.2):
        self.server = server.rstrip("/")
        self.worker_id = worker_id
        self.workdir = workdir
        self.jobs_root = os.path.join(workdir, "jobs")
        os.makedirs(self.jobs_root, exist_ok=True)
        self.client = WorkerClient(self.server, worker_id, secret)
        # 命令行显式 TTL 仅作兜底；正常以领取响应里网关通告的 lease_ttl 为准。
        self.lease_ttl_override = lease_ttl_override
        self.poll_interval = poll_interval
        self._stop = threading.Event()

    # -- 信号与生命周期 ------------------------------------------------------

    def request_stop(self, *_args: Any) -> None:
        self._stop.set()

    def _log(self, message: str) -> None:
        print("[worker %s] %s" % (self.worker_id, message), flush=True)

    def run(self) -> int:
        signal.signal(signal.SIGTERM, self.request_stop)
        signal.signal(signal.SIGINT, self.request_stop)
        self._log("started, gateway=%s, private workdir=%s"
                  % (self.server, self.workdir))
        while not self._stop.is_set():
            try:
                claim = self.client.claim("claim-" + uuid.uuid4().hex)
            except ApiError as exc:
                if exc.status == 401:
                    self._log("凭证被拒绝：%s；%ss 后重试" % (exc.message,
                                                              self.poll_interval * 5))
                else:
                    self._log("领取请求失败：%s %s；退避后继续"
                              % (exc.code, exc.message))
                self._wait(self.poll_interval * 5)
                continue
            except Exception as exc:  # 兜底：任何意外都不让进程退出
                self._log("领取异常 %r；退避后继续" % exc)
                self._wait(self.poll_interval * 5)
                continue
            if claim is None:
                self._wait(self.poll_interval)
                continue
            try:
                self._execute(claim)
            except Exception as exc:
                # _execute 内部已尽量回报 fail；这里保证主循环不死。
                self._log("阶段执行外层异常：%r" % exc)
        self._log("stopped")
        return 0

    def _wait(self, seconds: float) -> None:
        self._stop.wait(seconds)

    # -- 私有工作区管理 ------------------------------------------------------

    def _ws_dir(self, job_id: str) -> str:
        return os.path.join(self.jobs_root, job_id, "ws")

    def _rebuild_workspace(self, claim: dict[str, Any],
                           prev_result: Optional[dict[str, Any]]) -> str:
        """按网关下发/授权下载的已确认构件重建私有工作区（fresh/reload 共用）。"""
        job_id, stage_id, seq = claim["job_id"], claim["stage_id"], claim["seq"]
        token = claim["token"]
        need = claim["need"]
        ws = self._ws_dir(job_id)
        if os.path.exists(ws):
            shutil.rmtree(ws)
        input_hash = prev_result["output_hash"] if prev_result else "empty"
        fixtures.init_workspace(ws, job_id, seq, need, input_hash)
        if seq > 0:
            # 只下载当前租约允许的 prior 阶段构件（网关按租约作用域鉴权）。
            for prior in range(seq):
                data = self.client.fetch_artifact(
                    stage_id, token, prior, fixtures.ARTIFACT_FILE)
                with open(os.path.join(ws, "artifact-stage-%d.bin" % prior),
                          "wb") as fh:
                    fh.write(data)
        return ws

    # -- 心跳（独立线程；确定性拒绝才放弃） ----------------------------------

    def _start_heartbeat(self, claim: dict[str, Any]) -> tuple[
            threading.Event, threading.Event, threading.Thread]:
        stop = threading.Event()
        lost = threading.Event()
        ttl = float(self.lease_ttl_override
                    or claim.get("lease_ttl") or 15.0)
        interval = max(0.2, ttl / 3.0)

        def loop() -> None:
            while not stop.wait(interval):
                try:
                    self.client.heartbeat(
                        claim["stage_id"], claim["token"], claim["fencing"])
                except ApiError as exc:
                    if exc.lease_lost or exc.status in (401, 404):
                        # 租约过期/易主/回收：主流程必须放弃本次写入
                        lost.set()
                        return
                    # 其余（网关重启、5xx、传输错误）下一拍继续续租
                except Exception:
                    pass

        thread = threading.Thread(
            target=loop, name="hb-%s" % claim["stage_id"][-6:], daemon=True)
        thread.start()
        return stop, lost, thread

    # -- 阶段执行 ------------------------------------------------------------

    def _execute(self, claim: dict[str, Any]) -> None:
        job_id, stage_id = claim["job_id"], claim["stage_id"]
        seq, need, path = claim["seq"], claim["need"], claim["path"]
        prev_result = claim.get("prev_result")
        hb_stop: Optional[threading.Event] = None
        hb_thread: Optional[threading.Thread] = None
        try:
            if path == "reuse":
                ws = self._ws_dir(job_id)
                if not os.path.isdir(ws):  # 防御：本地工作区意外丢失 → 走边界重建
                    self._log("reuse 工作区缺失，退化为 reload 重建 job=%s seq=%d"
                              % (job_id, seq))
                    path = "reload"
                    ws = self._rebuild_workspace(claim, prev_result)
            else:
                ws = self._rebuild_workspace(claim, prev_result)

            # 登记实际装载（仅有效租约持有者被接受）
            try:
                self.client.report_loaded(
                    stage_id, claim["token"], claim["fencing"], need,
                    "loaded-" + uuid.uuid4().hex)
            except ApiError as exc:
                if exc.lease_lost:
                    self._log("装载登记被拒，放弃该阶段：%s" % exc.message)
                    return
                raise

            hb_stop, hb_lost, hb_thread = self._start_heartbeat(claim)

            result = fixtures.run_stage(
                claim["spec"], job_id, seq, ws, prev_result)

            if hb_lost.is_set():
                self._log("执行期间租约失效，绝不写入进度 job=%s stage=%s"
                          % (job_id, stage_id))
                return

            artifact_path = os.path.join(ws, fixtures.ARTIFACT_FILE)
            manifest_path = os.path.join(ws, fixtures.MANIFEST_FILE)
            with open(artifact_path, "rb") as fh:
                artifact = fh.read()
            manifest: Optional[bytes] = None
            if os.path.exists(manifest_path):
                with open(manifest_path, "rb") as fh:
                    manifest = fh.read()

            # 确认（同一 request_id 的网络重试由 client 内部完成）
            self.client.complete_stage(
                stage_id, claim["token"], claim["fencing"], result,
                artifact, manifest, "complete-" + uuid.uuid4().hex)
            self._log("阶段已确认 job=%s seq=%d path=%s hash=%s"
                      % (job_id, seq, path, result.get("output_hash", "")[:12]))
        except ApiError as exc:
            if exc.lease_lost:
                self._log("确认/回报时租约已失效，放弃本次写入：%s" % exc.message)
                return
            self._report_failure(claim, "gateway error %s: %s"
                                        % (exc.code, exc.message))
        except Exception as exc:
            self._log("阶段执行异常 job=%s stage=%s：%r" % (job_id, stage_id, exc))
            self._report_failure(claim, repr(exc))
        finally:
            if hb_stop is not None:
                hb_stop.set()
            if hb_thread is not None:
                hb_thread.join(timeout=2.0)

    def _report_failure(self, claim: dict[str, Any], error: str) -> None:
        try:
            self.client.fail_stage(
                claim["stage_id"], claim["token"], claim["fencing"],
                error[:2000], "fail-" + uuid.uuid4().hex)
        except ApiError as exc:
            if not exc.lease_lost:
                self._log("失败回报也被拒绝：%s %s" % (exc.code, exc.message))
        except Exception as exc:
            self._log("失败回报传输异常（租约过期后会由 reaper 接手）：%r" % exc)


class DirectWorker:
    """旧版直连模式（保留向后兼容）：worker 直接打开 SQLite 与共享构件目录。

    新部署应使用默认的 HTTP 边界模式（不传 ``--db``）；本类仅为兼容既有
    脚本/测试而保留，调度语义与网关边界共用 ``buildq.db.Scheduler``
    （含精确 reaper 与死锁撤约修复）。
    """

    def __init__(self, db_path: str, workdir: str, worker_id: Optional[str] = None,
                 lease_ttl: float = dbmod.DEFAULT_LEASE_TTL,
                 poll_interval: float = 0.2):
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
        self._hb_stop: Optional[threading.Event] = None
        self._hb_lost = threading.Event()
        self._hb_thread: Optional[threading.Thread] = None

    def request_stop(self, *_args: Any) -> None:
        self._stop.set()

    def run(self) -> int:
        signal.signal(signal.SIGTERM, self.request_stop)
        signal.signal(signal.SIGINT, self.request_stop)
        dbmod.log_event(self.conn, "worker_started", worker_id=self.worker_id)
        self.conn.commit()
        while not self._stop.is_set():
            try:
                self.sched.reap_expired_leases()
                claim = self.sched.claim_next_stage(self.worker_id)
            except Exception as exc:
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
        return 0

    def _wait(self, seconds: float) -> None:
        self._stop.wait(seconds)

    def _ws_dir(self, job_id: str) -> str:
        return os.path.join(self.jobs_root, job_id, "ws")

    def _artifact_dir(self, job_id: str, seq: int) -> str:
        return os.path.join(self.art_root, job_id, str(seq))

    def _snapshot_artifact(self, job_id: str, seq: int, ws_dir: str) -> None:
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
        ws = self._ws_dir(job_id)
        if os.path.exists(ws):
            shutil.rmtree(ws)
        input_hash = prev_result["output_hash"] if prev_result else "empty"
        fixtures.init_workspace(ws, job_id, seq, need, input_hash)
        if seq > 0:
            for prior in range(seq):
                src = self._artifact_dir(job_id, prior)
                if os.path.isdir(src):
                    shutil.copy2(
                        os.path.join(src, fixtures.ARTIFACT_FILE),
                        os.path.join(ws, "artifact-stage-%d.bin" % prior))
        return ws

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
                    self._hb_lost.set()
                    return

        self._hb_thread = threading.Thread(
            target=loop, name="hb-%s" % claim["stage_id"][-6:], daemon=True)
        self._hb_thread.start()

    def _stop_heartbeat(self) -> None:
        if self._hb_stop is not None:
            self._hb_stop.set()
        if self._hb_thread is not None:
            self._hb_thread.join(timeout=2.0)
            self._hb_thread = None

    def _execute(self, claim: dict[str, Any]) -> None:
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
                if not os.path.isdir(ws):
                    path = dbmod.PATH_RELOAD
                    ws = self._rebuild_workspace(job_id, seq, need, prev_result)
            else:
                ws = self._rebuild_workspace(job_id, seq, need, prev_result)

            if not self.sched.mark_loaded(job_id, claim["token"], need):
                dbmod.log_event(self.conn, "lease_lost_before_load", job_id=job_id,
                                stage_id=stage_id, worker_id=self.worker_id)
                return
            self._start_heartbeat(claim)

            result = fixtures.run_stage(
                claim["spec"], job_id, seq, ws, prev_result)

            if self._hb_lost.is_set():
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


def _load_cred_file(path: str) -> dict[str, str]:
    with open(path, "r", encoding="utf-8") as fh:
        cred = json.load(fh)
    worker_id = str(cred["worker_id"])
    secret = str(cred["secret"])
    if not worker_id or not secret:
        raise SystemExit("凭证文件 %s 缺少 worker_id/secret" % path)
    return {"worker_id": worker_id, "secret": secret}


def main(argv: Optional[list[str]] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        description="buildq 工作进程（默认经 HTTP 访问边界领取与执行；--db 为旧版直连兼容模式）")
    parser.add_argument("--server", default="http://127.0.0.1:8080",
                        help="buildq 网关地址（新边界模式，默认）")
    parser.add_argument("--db", default=None,
                        help="旧版直连模式：SQLite 队列数据库路径；给出后忽略 --server/凭证")
    parser.add_argument("--workdir", required=True,
                        help="本 worker 私有的工作区根目录（直连模式下还用于共享构件快照）")
    parser.add_argument("--worker-id", default=None,
                        help="worker 进程名/身份；HTTP 模式下与 --cred-file 同时给出时以凭证为准")
    parser.add_argument("--worker-secret", default=None,
                        help="注册密钥（也可用环境变量 BUILDQ_WORKER_SECRET）")
    parser.add_argument("--cred-file", default=None,
                        help="凭证 JSON 文件（buildq.cli enroll-worker 生成，建议 0600）")
    parser.add_argument("--lease-ttl", type=float, default=None,
                        help="租约 TTL：直连模式默认 15s；HTTP 模式为心跳兜底，默认用网关通告值")
    parser.add_argument("--poll-interval", type=float, default=0.2)
    args = parser.parse_args(argv)

    # 旧版直连模式：直接打开 SQLite（仅用于兼容既有部署/脚本；新验证走 HTTP 边界）
    if args.db:
        direct = DirectWorker(args.db, args.workdir, worker_id=args.worker_id,
                                lease_ttl=args.lease_ttl or dbmod.DEFAULT_LEASE_TTL,
                                poll_interval=args.poll_interval)
        return direct.run()

    cred: Optional[dict[str, str]] = None
    if args.cred_file:
        cred = _load_cred_file(args.cred_file)
    elif args.worker_secret or os.environ.get("BUILDQ_WORKER_SECRET"):
        secret = args.worker_secret or os.environ["BUILDQ_WORKER_SECRET"]
        worker_id = args.worker_id or ("worker-%s" % uuid.uuid4().hex[:8])
        cred = {"worker_id": worker_id, "secret": secret}

    if cred is not None:
        worker_id, secret = cred["worker_id"], cred["secret"]
    else:
        # 无预置凭证：以给定 ID（或随机 ID）自动注册一个全新身份。
        worker_id = args.worker_id or ("worker-%s" % uuid.uuid4().hex[:8])
        try:
            info = enroll_worker(args.server, worker_id)
        except Exception as exc:
            raise SystemExit(
                "无法向网关注册 worker %s：%r\n"
                "若该 worker_id 已注册，请用 buildq.cli enroll-worker 取得凭证"
                "并通过 --cred-file/--worker-secret 提供。" % (worker_id, exc))
        worker_id = info["worker_id"]
        secret = info["secret"]
        print("[worker %s] 已自动注册，secret 仅本次显示：%s"
              % (worker_id, secret), flush=True)

    worker = Worker(args.server, args.workdir, worker_id, secret,
                    lease_ttl_override=args.lease_ttl,
                    poll_interval=args.poll_interval)
    return worker.run()


if __name__ == "__main__":
    raise SystemExit(main())
