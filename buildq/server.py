"""HTTP 接口：提交方接口 + worker 访问边界（同一个无状态网关）。

服务器是唯一持有 SQLite 与中央已确认构件库的进程：

* 提交方（人/CLI/curl）走 ``/jobs``、``/jobs/<id>``、``/quota`` 等只读/提交
  接口，与旧版完全兼容；
* worker 不再直接读 SQLite 或共享目录，而是走 ``/worker/*`` 新访问边界：
  注册凭证、幂等领取、续租、装载登记、确认（携带构件）、失败回报、
  按租约作用域读取所需已确认构件。

服务器本身不保存内存状态——全部状态都在 SQLite（WAL）与构件目录里，
所以杀掉重启后：已完成作业及结果照常查询，幂等重试仍能取回首次响应，
未完作业由 worker 从已确认进度继续。

接口一览
========

提交方接口（保持不变）
----------------------
``GET  /``                 本说明（人类可读 + 机器可读的端点清单）
``POST /jobs``             提交作业，body 为 {"name": ..., "priority": ..., "spec": {...}}
``GET  /jobs``             列出全部作业
``GET  /jobs/<id>``        作业详情与进度（含各阶段状态、最终结果）
``GET  /jobs/<id>/events`` 运行记录（可区分 fresh / reuse / reload 路径）
``GET  /quota``            工作区总额度、已用额度与各作业配额归属
``GET  /health``           健康检查

worker 边界（``/worker/*``，需要 worker 凭证）
---------------------------------------------
``POST /worker/enroll``                 注册 worker，返回一次性 secret
``POST /worker/claims``                 幂等领取下一阶段（body 含 request_id）
``POST /worker/leases/<stage>/heartbeat``   续租
``POST /worker/leases/<stage>/loaded``      登记工作区实际装载
``POST /worker/leases/<stage>/complete``   幂等确认阶段（result + 构件 base64）
``POST /worker/leases/<stage>/fail``        幂等回报阶段失败
``GET  /worker/leases/<stage>/artifacts``   列出本租约可读的历史构件
``GET  /worker/leases/<stage>/artifacts/<seq>/<name>``  读取指定已确认构件

除 enroll 外，所有 ``/worker/*`` 请求都带
``X-Worker-Id`` 与 ``Authorization: Bearer <secret>``；
租约作用域请求另带 ``X-Lease-Token``（领取响应里的 token）。
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlparse

from . import db as dbmod
from .gateway import ApiError, WorkerAPI

MAX_BODY_BYTES = 128 * 1024 * 1024

API_DOC = {
    "service": "buildq",
    "description": "单机持久化多阶段构建队列：SQLite 持久化、工作区配额调度、租约接管、worker 访问边界",
    "endpoints": {
        "POST /jobs": {
            "body": {
                "name": "作业名称（字符串）",
                "priority": "可选，整数，越大越优先",
                "spec": {
                    "stages": [
                        {
                            "name": "阶段名",
                            "workspace": "本阶段工作区额度（仅第 0 阶段需要）",
                            "grow": "下一阶段相对本阶段产物新增的额度",
                            "artifact": {"size": "产物占用单位", "load": "构件字节数"},
                            "sleep": "模拟构建秒数",
                        }
                    ]
                },
            },
            "returns": {"job_id": "作业 ID"},
        },
        "GET /jobs": "列出全部作业",
        "GET /jobs/<id>": "作业进度与最终结果",
        "GET /jobs/<id>/events": "运行事件记录（path: fresh | reuse | reload）",
        "GET /quota": "工作区总额度/已用/各作业归属",
        "GET /health": "健康检查",
        "POST /worker/enroll": "注册 worker：{\"worker_id\": \"w1\"} -> {\"secret\": ...}（仅首次）",
        "POST /worker/claims": "worker 幂等领取：{\"request_id\": \"<客户端生成>\"}；重试同 request_id 返回原领取结果",
        "POST /worker/leases/<stage_id>/heartbeat": "续租：body {\"fencing\": N}",
        "POST /worker/leases/<stage_id>/loaded": "登记装载：body {\"request_id\", \"loaded\": N}",
        "POST /worker/leases/<stage_id>/complete": "确认阶段：body {\"request_id\", \"fencing\", \"result\", \"artifact_b64\", \"manifest_b64\"}",
        "POST /worker/leases/<stage_id>/fail": "回报失败：body {\"request_id\", \"fencing\", \"error\"}",
        "GET /worker/leases/<stage_id>/artifacts": "列出当前租约可读的 prior 阶段构件",
        "GET /worker/leases/<stage_id>/artifacts/<seq>/<name>": "读取当前租约所需的已确认构件（仅 seq < 当前阶段）",
    },
    "worker_auth": [
        "所有 /worker/*（enroll 除外）需要 X-Worker-Id + Authorization: Bearer <enroll secret>",
        "租约作用域请求另需 X-Lease-Token（领取响应中的随机 token）",
        "知道其他作业号或 worker 进程名不能读取其构件或取回其领取结果",
        "租约过期后发起的读写一律拒绝（403/409）",
        "领取/确认按 (worker_id, request_id) 幂等：响应丢失或网关重启后重试返回原结果且只生效一次",
    ],
    "quota_semantics": [
        "各阶段须拿到足额工作区配额才能开始",
        "等待扩容时已留用的额度仍计入总额度",
        "扩容互等时调度器让部分作业交还工作区，之后重新装载（reload）接续",
        "同一进程可沿用已填好的工作区进入下一阶段（reuse）",
        "只有持有当前有效租约的进程能更新阶段进度与配额归属",
    ],
}


def _job_to_dict(row: Any, sched: dbmod.Scheduler) -> dict[str, Any]:
    stages = []
    for st in sched.list_stages(row["id"]):
        item = {
            "seq": st["seq"], "name": st["name"], "status": st["status"],
            "started_at": st["started_at"], "finished_at": st["finished_at"],
        }
        if st["result_json"]:
            item["result"] = json.loads(st["result_json"])
        stages.append(item)
    out = {
        "job_id": row["id"], "name": row["name"], "status": row["status"],
        "priority": row["priority"], "submitted_at": row["submitted_at"],
        "finished_at": row["finished_at"], "stages": stages,
    }
    if row["final_result_json"]:
        out["final_result"] = json.loads(row["final_result_json"])
    return out


def make_handler(db_path: str, artifact_root: str | None = None,
                 lease_ttl: float = dbmod.DEFAULT_LEASE_TTL):
    if artifact_root is None:
        artifact_root = os.path.join(os.path.dirname(os.path.abspath(db_path)),
                                    "artifacts")

    class Handler(BaseHTTPRequestHandler):
        server_version = "buildq/2.0"

        def log_message(self, fmt: str, *args: Any) -> None:  # 安静一点
            return

        # -- 基础响应 -------------------------------------------------------

        def _send(self, code: int, payload: Any,
                  extra_headers: dict[str, str] | None = None) -> None:
            body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            for key, value in (extra_headers or {}).items():
                self.send_header(key, value)
            self.end_headers()
            self.wfile.write(body)

        def _send_bytes(self, code: int, data: bytes, content_type: str,
                        headers: dict[str, str] | None = None) -> None:
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            for key, value in (headers or {}).items():
                self.send_header(key, value)
            self.end_headers()
            self.wfile.write(data)

        def _conn(self) -> sqlite3.Connection:
            return dbmod.connect(db_path)

        def _read_json(self) -> dict[str, Any]:
            try:
                length = int(self.headers.get("Content-Length", "0") or "0")
            except ValueError:
                raise ApiError(400, "bad_content_length", "非法 Content-Length")
            if length <= 0:
                return {}
            if length > MAX_BODY_BYTES:
                raise ApiError(413, "body_too_large", "请求体超过上限")
            raw = self.rfile.read(length)
            try:
                payload = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ApiError(400, "bad_json", "请求体不是合法 JSON: %s" % exc)
            if not isinstance(payload, dict):
                raise ApiError(400, "bad_body", "请求体必须是 JSON 对象")
            return payload

        def _api(self, conn: sqlite3.Connection) -> WorkerAPI:
            return WorkerAPI(conn, artifact_root, lease_ttl=lease_ttl)

        def _handle_api_error(self, exc: ApiError) -> None:
            self._send(exc.status, {"error": exc.message, "code": exc.code})

        # -- GET 路由 -------------------------------------------------------

        def do_GET(self) -> None:  # noqa: N802
            path = urlparse(self.path).path.rstrip("/") or "/"
            conn = self._conn()
            try:
                if path == "/" or path == "/docs":
                    self._send(200, API_DOC)
                elif path == "/health":
                    self._send(200, {"ok": True})
                elif path == "/jobs":
                    sched = dbmod.Scheduler(conn)
                    self._send(200, {"jobs": [_job_to_dict(r, sched)
                                              for r in sched.list_jobs()]})
                elif path == "/quota":
                    sched = dbmod.Scheduler(conn)
                    self._send(200, sched.quota_snapshot())
                elif path.startswith("/jobs/") and path.endswith("/events"):
                    job_id = path[len("/jobs/"):-len("/events")]
                    sched = dbmod.Scheduler(conn)
                    if not sched.get_job(job_id):
                        self._send(404, {"error": "job not found"})
                        return
                    events = [dict(e) for e in sched.list_events(job_id)]
                    self._send(200, {"job_id": job_id, "events": events})
                elif path.startswith("/jobs/"):
                    job_id = path[len("/jobs/"):]
                    sched = dbmod.Scheduler(conn)
                    row = sched.get_job(job_id)
                    if not row:
                        self._send(404, {"error": "job not found"})
                        return
                    self._send(200, _job_to_dict(row, sched))
                elif path.startswith("/worker/"):
                    self._route_worker_get(path, conn)
                else:
                    self._send(404, {"error": "unknown path", "docs": "/"})
            except ApiError as exc:
                self._handle_api_error(exc)
            except Exception as exc:  # 服务端兜底：不向客户端泄漏堆栈
                self._send(500, {"error": "internal error: %r" % exc,
                                 "code": "internal"})
            finally:
                conn.close()

        def _route_worker_get(self, path: str, conn: sqlite3.Connection) -> None:
            api = self._api(conn)
            # GET /worker/leases/<stage>/artifacts[ /<seq>/<name>]
            prefix = "/worker/leases/"
            if not path.startswith(prefix):
                self._send(404, {"error": "unknown worker path", "docs": "/"})
                return
            rest = path[len(prefix):]
            parts = [p for p in rest.split("/") if p != ""]
            token = self.headers.get("X-Lease-Token", "")
            if len(parts) == 2 and parts[1] == "artifacts":
                worker_id = api.authenticate(self.headers)
                result = api.list_artifacts(worker_id, parts[0], token)
                self._send(200, result)
                return
            if len(parts) == 4 and parts[1] == "artifacts":
                worker_id = api.authenticate(self.headers)
                data, meta = api.read_artifact(
                    worker_id, parts[0], token, parts[2], parts[3])
                self._send_bytes(
                    200, data, "application/octet-stream",
                    {"X-Artifact-Sha256": meta["sha256"],
                     "X-Artifact-Seq": str(meta["seq"]),
                     "X-Artifact-Name": meta["name"],
                     "X-Artifact-Job": meta["job_id"]})
                return
            self._send(404, {"error": "unknown worker path", "docs": "/"})

        # -- POST 路由 ------------------------------------------------------

        def do_POST(self) -> None:  # noqa: N802
            path = urlparse(self.path).path.rstrip("/")
            if path == "/jobs":
                self._handle_submit()
                return
            if path == "/worker/enroll":
                self._handle_enroll()
                return
            if path.startswith("/worker/"):
                conn = self._conn()
                try:
                    self._route_worker_post(path, conn)
                except ApiError as exc:
                    self._handle_api_error(exc)
                except Exception as exc:
                    self._send(500, {"error": "internal error: %r" % exc,
                                     "code": "internal"})
                finally:
                    conn.close()
                return
            self._send(404, {"error": "unknown path", "docs": "/"})

        def _handle_submit(self) -> None:
            try:
                payload = self._read_json()
                name = str(payload["name"])
                spec = payload["spec"]
                priority = int(payload.get("priority", 0))
                if not isinstance(spec, dict) or not spec.get("stages"):
                    raise ValueError("spec.stages 必须是非空数组")
            except ApiError as exc:
                self._handle_api_error(exc)
                return
            except Exception as exc:
                self._send(400, {"error": "invalid request: %s" % exc})
                return
            conn = self._conn()
            try:
                job_id = dbmod.submit_job(conn, name, spec, priority=priority)
                self._send(201, {"job_id": job_id,
                                 "progress": "/jobs/%s" % job_id})
            except Exception as exc:
                self._send(400, {"error": "submit failed: %s" % exc})
            finally:
                conn.close()

        def _handle_enroll(self) -> None:
            try:
                payload = self._read_json()
                worker_id = str(payload.get("worker_id", ""))
                conn = self._conn()
                try:
                    info = WorkerAPI(conn, artifact_root, lease_ttl).enroll(worker_id)
                    self._send(201, info)
                finally:
                    conn.close()
            except ApiError as exc:
                self._handle_api_error(exc)

        def _route_worker_post(self, path: str, conn: sqlite3.Connection) -> None:
            api = self._api(conn)
            payload = self._read_json()  # 解析失败会抛 ApiError，由 do_POST 兜底
            worker_id = api.authenticate(self.headers)
            token = self.headers.get("X-Lease-Token", "")
            fencing_raw = self.headers.get("X-Lease-Fencing")

            if path == "/worker/claims":
                response, replayed = api.claim(worker_id, payload)
                self._send(200, response,
                           {"Idempotent-Replay": "true" if replayed else "false"})
                return

            prefix = "/worker/leases/"
            if not path.startswith(prefix):
                self._send(404, {"error": "unknown worker path", "docs": "/"})
                return
            rest = path[len(prefix):]
            parts = [p for p in rest.split("/") if p != ""]
            if len(parts) != 2:
                self._send(404, {"error": "unknown worker path", "docs": "/"})
                return
            stage_id, action = parts
            try:
                fencing = int(payload.get("fencing", fencing_raw or -1))
            except (TypeError, ValueError):
                fencing = -1

            if action == "heartbeat":
                result = api.heartbeat(worker_id, stage_id, token, fencing)
                self._send(200, result)
            elif action == "loaded":
                result = api.report_loaded(
                    worker_id, stage_id, token, fencing,
                    payload.get("loaded", 0))
                self._send(200, result)
            elif action == "complete":
                response, replayed = api.complete(worker_id, stage_id, token, payload)
                self._send(200, response,
                           {"Idempotent-Replay": "true" if replayed else "false"})
            elif action == "fail":
                response, replayed = api.fail(worker_id, stage_id, token, payload)
                self._send(200, response,
                           {"Idempotent-Replay": "true" if replayed else "false"})
            else:
                self._send(404, {"error": "unknown worker action", "docs": "/"})

    return Handler


def _start_reaper(db_path: str, lease_ttl: float, interval: float = 0.2) -> None:
    """后台回收过期租约 + 清理过期幂等记录：worker 不直接接触数据库。"""
    def loop() -> None:
        conn = dbmod.connect(db_path)
        sched = dbmod.Scheduler(conn, lease_ttl=lease_ttl)
        ticks = 0
        while True:
            time.sleep(interval)
            ticks += 1
            try:
                sched.reap_expired_leases()
                # 幂等记录只需要覆盖重试窗口（秒级）与网关重启；
                # 每 ~60s 清理一次 24h 前的记录，避免空闲轮询撑大表。
                if ticks % 300 == 0:
                    conn.execute("DELETE FROM idempotency WHERE created_at < ?",
                                 (time.time() - 86400.0,))
                    conn.commit()
            except Exception:
                # 数据库瞬时锁等错误：下一轮再试，绝不让后台线程退出
                time.sleep(interval)
        # conn 随进程生命周期存在，无需关闭

    threading.Thread(target=loop, name="buildq-reaper", daemon=True).start()


def serve(db_path: str, host: str, port: int, workspace_quota: int,
          artifact_root: str | None = None,
          lease_ttl: float = dbmod.DEFAULT_LEASE_TTL) -> None:
    conn = dbmod.connect(db_path)
    dbmod.init_db(conn, workspace_quota)
    conn.close()
    if artifact_root is None:
        artifact_root = os.path.join(os.path.dirname(os.path.abspath(db_path)),
                                    "artifacts")
    os.makedirs(artifact_root, exist_ok=True)
    _start_reaper(db_path, lease_ttl)
    httpd = ThreadingHTTPServer((host, port),
                                make_handler(db_path, artifact_root, lease_ttl))
    print("buildq gateway on http://%s:%d (db=%s, artifacts=%s, "
          "workspace_quota=%d, lease_ttl=%ss)"
          % (host, port, db_path, artifact_root, workspace_quota, lease_ttl),
          flush=True)
    httpd.serve_forever()


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="buildq HTTP 队列网关（提交方接口 + worker 边界）")
    parser.add_argument("--db", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--workspace-quota", type=int, default=16)
    parser.add_argument("--artifact-root", default=None,
                        help="中央已确认构件目录（默认 <db 所在目录>/artifacts）")
    parser.add_argument("--lease-ttl", type=float, default=dbmod.DEFAULT_LEASE_TTL,
                        help="租约有效期秒数（worker 按 TTL/3 心跳）")
    args = parser.parse_args(argv)
    serve(args.db, args.host, args.port, args.workspace_quota,
          artifact_root=args.artifact_root, lease_ttl=args.lease_ttl)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
