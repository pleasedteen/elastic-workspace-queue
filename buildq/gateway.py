"""worker 访问边界（网关侧服务）。

worker 不再直接打开 SQLite，也不读取服务器或其他进程的目录；领取、续租、
装载登记、确认、失败回报与构件读取全部经过本模块，由 HTTP 层暴露为
``/worker/*`` 端点。

鉴权与授权模型
==============

* **worker 凭证**：注册时得到不可猜测的 ``secret``（只保存 sha256），
  每个请求带 ``X-Worker-Id`` + ``Authorization: Bearer <secret>``。
  知道别人的 worker_id（进程名）无法通过认证。
* **租约能力令牌**：领取成功响应里的随机 ``token``（外加 fencing）是
  针对该阶段租约的能力凭证；所有租约作用域请求还要带 ``X-Lease-Token``，
  且必须与租约行的 token / worker / fencing 全部匹配。
* **构件最小可读范围**：构件读取端点只按路径里的 ``stage_id`` 找租约，
  从租约派生 ``job_id``，并且只允许读**当前阶段之前**（``seq < 当前 seq``）
  且已确认的构件——worker 无法通过猜测其他作业号/阶段号读到别人的构件。
* **租约失效即拒绝新读写**：所有租约作用域的读/写都校验
  ``expires_at > now``；过期后（无论 reaper 是否已经回收）一律 403/409。
* **幂等**：领取与确认请求携带客户端生成的 ``request_id``，幂等记录与
  状态变更在同一事务提交；重试同一请求返回首次响应，调度效果只发生一次，
  网关重启后记录仍在 SQLite 中。
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import os
import re
import secrets
import sqlite3
import time
from typing import Any, Optional

from . import db as dbmod
from . import fixtures

WORKER_ID_RE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")
REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
SEQ_RE = re.compile(r"^[0-9]{1,6}$")

# 允许经边界读写的构件文件名（夹具产物 + 清单），拒绝任何路径穿越。
ARTIFACT_NAMES = {fixtures.ARTIFACT_FILE, fixtures.MANIFEST_FILE}
MAX_ARTIFACT_BYTES = 64 * 1024 * 1024


class ApiError(Exception):
    """HTTP 层错误：带状态码与机器可读 code。"""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


class ArtifactStore:
    """网关持有的中央已确认构件库（worker 只能经 API 按租约读取）。

    布局::

        <root>/<job_id>/<seq>/artifact.bin
        <root>/<job_id>/<seq>/manifest.json
    """

    def __init__(self, root: str):
        self.root = root
        os.makedirs(root, exist_ok=True)

    @staticmethod
    def _safe_job(job_id: str) -> str:
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", job_id or ""):
            raise ApiError(400, "bad_job_id", "非法作业标识")
        return job_id

    def _dir(self, job_id: str, seq: int) -> str:
        return os.path.join(self.root, self._safe_job(job_id), str(int(seq)))

    def put(self, job_id: str, seq: int, name: str, data: bytes) -> str:
        if name not in ARTIFACT_NAMES:
            raise ApiError(400, "bad_artifact_name", "不支持的构件文件名")
        if len(data) > MAX_ARTIFACT_BYTES:
            raise ApiError(413, "artifact_too_large", "构件超过大小上限")
        d = self._dir(job_id, seq)
        os.makedirs(d, exist_ok=True)
        final = os.path.join(d, name)
        tmp = os.path.join(d, ".%s.tmp-%s" % (name, secrets.token_hex(8)))
        try:
            with open(tmp, "wb") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, final)  # 原子就位：读端要么看不到要么看到完整文件
        finally:
            try:
                os.unlink(tmp)
            except OSError:
                pass
        return final

    def get(self, job_id: str, seq: int, name: str) -> Optional[bytes]:
        if name not in ARTIFACT_NAMES:
            raise ApiError(404, "artifact_not_found", "构件不存在")
        path = os.path.join(self._dir(job_id, seq), name)
        if not os.path.isfile(path):
            return None
        with open(path, "rb") as fh:
            return fh.read()

    def descriptor(self, job_id: str, seq: int) -> dict[str, Any]:
        d = self._dir(job_id, seq)
        files = []
        for name in sorted(ARTIFACT_NAMES):
            path = os.path.join(d, name)
            if os.path.isfile(path):
                with open(path, "rb") as fh:
                    data = fh.read()
                files.append({
                    "name": name,
                    "size": len(data),
                    "sha256": hashlib.sha256(data).hexdigest(),
                })
        return {"seq": int(seq), "files": files}


class WorkerAPI:
    """每个 HTTP 请求一个实例：持有自己的 SQLite 连接与构件库引用。"""

    def __init__(self, conn: sqlite3.Connection, artifact_root: str,
                 lease_ttl: float = dbmod.DEFAULT_LEASE_TTL):
        self.conn = conn
        self.store = ArtifactStore(artifact_root)
        self.lease_ttl = lease_ttl

    # -- worker 身份 --------------------------------------------------------

    def enroll(self, worker_id: str) -> dict[str, str]:
        """注册一个新 worker 并返回一次性密钥。已存在的 ID 拒绝重复注册。"""
        if not WORKER_ID_RE.match(worker_id or ""):
            raise ApiError(400, "bad_worker_id",
                           "worker_id 只允许字母数字 _ . - 且长度 1..64")
        secret = secrets.token_urlsafe(24)
        secret_hash = hashlib.sha256(secret.encode("utf-8")).hexdigest()
        now = time.time()
        try:
            self.conn.execute(
                "INSERT INTO workers(worker_id, secret_hash, created_at, last_seen_at)"
                " VALUES(?,?,?,?)",
                (worker_id, secret_hash, now, now))
        except sqlite3.IntegrityError:
            raise ApiError(409, "worker_exists",
                           "worker_id 已注册；请使用注册时返回的 secret/凭证文件")
        return {"worker_id": worker_id, "secret": secret}

    def authenticate(self, headers: Any) -> str:
        """校验 worker 凭证头，返回可信 worker_id。失败抛 ApiError(401)。"""
        worker_id = (headers.get("X-Worker-Id") or "").strip()
        auth = headers.get("Authorization") or ""
        secret = ""
        if auth.startswith("Bearer "):
            secret = auth[len("Bearer "):].strip()
        if not worker_id or not secret:
            raise ApiError(401, "unauthorized",
                           "需要 X-Worker-Id 与 Authorization: Bearer <secret>")
        row = self.conn.execute(
            "SELECT secret_hash FROM workers WHERE worker_id=?",
            (worker_id,)).fetchone()
        if row is None or not hmac.compare_digest(
                row["secret_hash"],
                hashlib.sha256(secret.encode("utf-8")).hexdigest()):
            # 恒定时间失败路径，不区分“未知 worker”与“密钥错误”
            raise ApiError(401, "bad_credentials", "worker 凭证无效")
        try:
            self.conn.execute(
                "UPDATE workers SET last_seen_at=? WHERE worker_id=?",
                (time.time(), worker_id))
        except sqlite3.Error:
            pass
        return worker_id

    # -- 工具 ---------------------------------------------------------------

    @staticmethod
    def _request_id(payload: dict[str, Any]) -> str:
        rid = payload.get("request_id")
        if not isinstance(rid, str) or not REQUEST_ID_RE.match(rid):
            raise ApiError(400, "bad_request_id",
                           "request_id 必须是 1..128 字符的 [A-Za-z0-9_.:-]")
        return rid

    def _sched(self) -> dbmod.Scheduler:
        return dbmod.Scheduler(self.conn, lease_ttl=self.lease_ttl)

    def reap(self) -> int:
        """顺手回收过期租约（后台 reaper 之外的请求内兜底）。"""
        return self._sched().reap_expired_leases()

    def _authorize_lease(self, worker_id: str, stage_id: str, token: str,
                         fencing: Any, *, for_read: bool) -> sqlite3.Row:
        """租约作用域统一鉴权：凭证身份 + 能力令牌 + fencing + 未过期。"""
        if not stage_id or not token:
            raise ApiError(401, "lease_token_required", "缺少 X-Lease-Token")
        if fencing is None:
            fencing_i: Optional[int] = None  # 构件读取只凭能力令牌
        else:
            try:
                fencing_i = int(fencing)
            except (TypeError, ValueError):
                fencing_i = -1
        now = time.time()
        lease, status = dbmod.validate_lease(
            self.conn, stage_id, token, fencing_i, worker_id, now,
            require_live=True)
        if status == "expired":
            raise ApiError(403 if for_read else 409, "lease_expired",
                           "租约已失效，本次读写被拒绝")
        if status == "invalid":
            raise ApiError(403, "lease_forbidden",
                           "租约令牌不匹配或租约已易主/回收")
        assert lease is not None
        return lease

    # -- 领取（幂等） -------------------------------------------------------

    def claim(self, worker_id: str, payload: dict[str, Any]) -> tuple[dict, bool]:
        request_id = self._request_id(payload)
        request_hash = dbmod.canonical_request_hash(payload)
        self.reap()
        try:
            return self._sched().claim_idempotent(
                worker_id, request_id, request_hash)
        except dbmod.IdempotencyConflict:
            raise ApiError(409, "idempotency_conflict",
                           "同一 request_id 对应不同请求体")

    # -- 续租 ---------------------------------------------------------------

    def heartbeat(self, worker_id: str, stage_id: str, token: str,
                  fencing: int) -> dict[str, Any]:
        self._authorize_lease(worker_id, stage_id, token, fencing, for_read=False)
        ok = self._sched().heartbeat(
            # heartbeat 内部按 stage_id 查租约；job_id 仅用于更新 allocation
            self._job_of_stage(stage_id), stage_id, token, fencing)
        if not ok:
            raise ApiError(409, "lease_lost", "续租被拒绝：租约已失效或阶段状态变化")
        return {"ok": True, "expires_at": time.time() + self.lease_ttl,
                "lease_ttl": self.lease_ttl}

    def _job_of_stage(self, stage_id: str) -> str:
        row = self.conn.execute(
            "SELECT job_id FROM stages WHERE id=?", (stage_id,)).fetchone()
        if row is None:
            raise ApiError(404, "stage_not_found", "阶段不存在")
        return row["job_id"]

    # -- 装载登记 -----------------------------------------------------------

    def report_loaded(self, worker_id: str, stage_id: str, token: str,
                      fencing: int, loaded: int) -> dict[str, Any]:
        try:
            loaded_i = int(loaded)
        except (TypeError, ValueError):
            raise ApiError(400, "bad_loaded", "loaded 必须是整数")
        lease = self._authorize_lease(worker_id, stage_id, token, fencing,
                                     for_read=False)
        conn = self.conn
        conn.execute("BEGIN IMMEDIATE")
        try:
            outcome = self._sched().report_loaded_in_tx(
                conn, lease["job_id"], stage_id, token, fencing, worker_id,
                loaded_i, time.time())
            if outcome != "ok":
                conn.rollback()
                raise ApiError(409, "lease_%s" % outcome, "装载登记被拒绝")
            conn.commit()
            return {"ok": True, "loaded": loaded_i}
        except ApiError:
            raise
        except Exception:
            conn.rollback()
            raise

    # -- 阶段确认（幂等，携带构件字节） --------------------------------------

    def complete(self, worker_id: str, stage_id: str, token: str,
                 payload: dict[str, Any]) -> tuple[dict, bool]:
        request_id = self._request_id(payload)
        request_hash = dbmod.canonical_request_hash(payload)
        fencing = payload.get("fencing")
        result = payload.get("result")
        if not isinstance(result, dict):
            raise ApiError(400, "bad_result", "result 必须是对象")
        artifact = self._decode_b64(payload.get("artifact_b64"), "artifact_b64")
        manifest = self._decode_b64(payload.get("manifest_b64"), "manifest_b64",
                                    required=False)

        conn = self.conn
        conn.execute("BEGIN IMMEDIATE")
        try:
            cached = dbmod.idempotency_get(conn, worker_id, request_id, request_hash)
            if cached is not None:
                conn.commit()
                return cached, True

            lease, status = dbmod.validate_lease(
                conn, stage_id, token, _as_int(fencing), worker_id,
                time.time(), require_live=True)
            if status == "expired":
                conn.rollback()
                raise ApiError(409, "lease_expired",
                               "租约已失效，确认写入被拒绝")
            if status == "invalid" or lease is None:
                conn.rollback()
                raise ApiError(403, "lease_forbidden",
                               "租约令牌不匹配或租约已易主/回收")
            stage = conn.execute("SELECT * FROM stages WHERE id=?",
                                 (stage_id,)).fetchone()
            if stage is None or stage["status"] != dbmod.STAGE_RUNNING:
                conn.rollback()
                raise ApiError(409, "stage_not_running",
                               "阶段不在 running 状态，不能确认")

            job_id = lease["job_id"]
            seq = int(stage["seq"])
            # 构件先原子落到网关构件库；构件读接口只对 succeeded 阶段开放，
            # 因此即便随后事务失败产生孤儿文件也不会被越权读到。
            self.store.put(job_id, seq, fixtures.ARTIFACT_FILE, artifact)
            if manifest is not None:
                self.store.put(job_id, seq, fixtures.MANIFEST_FILE, manifest)

            outcome = self._sched().complete_in_tx(
                conn, job_id, stage_id, token, _as_int(fencing), result,
                worker_id, time.time(), check_expiry=True)
            if outcome != "ok":
                conn.rollback()
                raise ApiError(409, "lease_%s" % outcome, "阶段确认被拒绝")

            job_row = conn.execute("SELECT status FROM jobs WHERE id=?",
                                   (job_id,)).fetchone()
            response = {
                "ok": True,
                "job_id": job_id,
                "stage_id": stage_id,
                "seq": seq,
                "job_status": job_row["status"],
            }
            dbmod.idempotency_put(conn, worker_id, request_id, "complete",
                                  request_hash, 200, response)
            conn.commit()
            return response, False
        except dbmod.IdempotencyConflict:
            conn.rollback()
            raise ApiError(409, "idempotency_conflict",
                           "同一 request_id 对应不同请求体")
        except ApiError:
            raise
        except Exception:
            conn.rollback()
            raise

    # -- 阶段失败回报（幂等） -----------------------------------------------

    def fail(self, worker_id: str, stage_id: str, token: str,
             payload: dict[str, Any]) -> tuple[dict, bool]:
        request_id = self._request_id(payload)
        request_hash = dbmod.canonical_request_hash(payload)
        fencing = payload.get("fencing")
        error = str(payload.get("error", "stage failed"))[:2000]

        conn = self.conn
        conn.execute("BEGIN IMMEDIATE")
        try:
            cached = dbmod.idempotency_get(conn, worker_id, request_id, request_hash)
            if cached is not None:
                conn.commit()
                return cached, True
            lease, status = dbmod.validate_lease(
                conn, stage_id, token, _as_int(fencing), worker_id,
                time.time(), require_live=True)
            if status == "expired":
                conn.rollback()
                raise ApiError(409, "lease_expired", "租约已失效，失败回报被拒绝")
            if status == "invalid" or lease is None:
                conn.rollback()
                raise ApiError(403, "lease_forbidden", "租约校验失败")
            outcome = self._sched().fail_in_tx(
                conn, lease["job_id"], stage_id, token, _as_int(fencing),
                error, worker_id, time.time(), check_expiry=True)
            if outcome != "ok":
                conn.rollback()
                raise ApiError(409, "lease_%s" % outcome, "失败回报被拒绝")
            response = {"ok": True, "job_id": lease["job_id"],
                        "stage_id": stage_id, "job_status": dbmod.JOB_FAILED}
            dbmod.idempotency_put(conn, worker_id, request_id, "fail",
                                  request_hash, 200, response)
            conn.commit()
            return response, False
        except dbmod.IdempotencyConflict:
            conn.rollback()
            raise ApiError(409, "idempotency_conflict",
                           "同一 request_id 对应不同请求体")
        except ApiError:
            raise
        except Exception:
            conn.rollback()
            raise

    # -- 构件读取（严格租约作用域） -----------------------------------------

    def list_artifacts(self, worker_id: str, stage_id: str,
                       token: str) -> dict[str, Any]:
        lease = self._authorize_lease(worker_id, stage_id, token, None,
                                      for_read=True)
        stage = self.conn.execute(
            "SELECT seq FROM stages WHERE id=?", (stage_id,)).fetchone()
        if stage is None:
            raise ApiError(404, "stage_not_found", "阶段不存在")
        current_seq = int(stage["seq"])
        items = [self.store.descriptor(lease["job_id"], seq)
                 for seq in range(current_seq)]
        return {"job_id": lease["job_id"], "stage_id": stage_id,
                "current_seq": current_seq, "artifacts": items}

    def read_artifact(self, worker_id: str, stage_id: str, token: str,
                      seq_raw: str, name: str) -> tuple[bytes, dict[str, Any]]:
        lease = self._authorize_lease(worker_id, stage_id, token, None,
                                      for_read=True)
        if not SEQ_RE.match(seq_raw or ""):
            raise ApiError(400, "bad_seq", "非法阶段序号")
        seq = int(seq_raw)
        if name not in ARTIFACT_NAMES:
            raise ApiError(404, "artifact_not_found", "构件不存在")
        stage = self.conn.execute(
            "SELECT seq, status FROM stages WHERE id=?", (stage_id,)).fetchone()
        if stage is None:
            raise ApiError(404, "stage_not_found", "阶段不存在")
        # 关键边界：只能读当前租约阶段**之前**的已确认构件。
        if seq >= int(stage["seq"]):
            raise ApiError(403, "artifact_out_of_scope",
                           "当前租约只允许读取本阶段之前的已确认构件")
        prior = self.conn.execute(
            "SELECT status FROM stages WHERE job_id=? AND seq=?",
            (lease["job_id"], seq)).fetchone()
        if prior is None or prior["status"] != dbmod.STAGE_SUCCEEDED:
            raise ApiError(404, "artifact_not_confirmed",
                           "目标阶段没有已确认构件")
        data = self.store.get(lease["job_id"], seq, name)
        if data is None:
            raise ApiError(404, "artifact_missing", "网关构件库中缺少该构件")
        meta = {"seq": seq, "name": name, "size": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
                "job_id": lease["job_id"]}
        return data, meta

    # -- 辅助 ---------------------------------------------------------------

    @staticmethod
    def _decode_b64(value: Any, field: str, required: bool = True) -> bytes:
        if value is None:
            if required:
                raise ApiError(400, "missing_artifact", "缺少 %s" % field)
            return b""
        if not isinstance(value, str):
            raise ApiError(400, "bad_artifact", "%s 必须是 base64 字符串" % field)
        try:
            data = base64.b64decode(value, validate=True)
        except (ValueError, binascii.Error):
            raise ApiError(400, "bad_artifact", "%s 不是合法 base64" % field)
        if len(data) > MAX_ARTIFACT_BYTES:
            raise ApiError(413, "artifact_too_large", "构件超过大小上限")
        return data


def _as_int(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return -1
