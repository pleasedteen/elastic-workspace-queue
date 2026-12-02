"""HTTP 接口：提交方通过有说明的 REST 接口提交作业、查看进度、获取结果。

服务器本身无状态——全部状态都在 SQLite 里，所以杀掉重启后：
* 已完成作业及结果照常查询；
* 未完作业由工作进程从已确认进度继续。

接口一览
========

``GET  /``                 本说明（人类可读 + 机器可读的端点清单）
``POST /jobs``             提交作业，body 为 {"name": ..., "priority": ..., "spec": {...}}
``GET  /jobs``             列出全部作业
``GET  /jobs/<id>``        作业详情与进度（含各阶段状态、最终结果）
``GET  /jobs/<id>/events`` 运行记录（可区分 fresh / reuse / reload 路径）
``GET  /quota``            工作区总额度、已用额度与各作业配额归属
``GET  /health``           健康检查
"""

from __future__ import annotations

import json
import sqlite3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlparse

from . import db as dbmod

API_DOC = {
    "service": "buildq",
    "description": "单机持久化多阶段构建队列：SQLite 持久化、工作区配额调度、租约接管",
    "endpoints": {
        "POST /jobs": {
            "body": {
                "name": "作业名称（字符串）",
                "priority": "可选，整数，越大越优先",
                "spec": {
                    "stages": [
                        {
                            "name": "阶段名",
                            "deps": "可选，直接前置阶段：序号(int) 或阶段名(str) 的数组；"
                                    "缺省为上一阶段（即顺序作业）。可形成分叉/汇合 DAG；"
                                    "循环依赖在提交时拒绝",
                            "workspace": "本阶段工作区额度（仅无前置的根阶段需要）",
                            "grow": "下一阶段相对本阶段产物新增的额度",
                            "artifact": {"size": "产物占用单位", "load": "构件字节数"},
                            "sleep": "模拟构建秒数",
                        }
                    ]
                },
            },
            "returns": {"job_id": "作业 ID"},
            "errors": {"400": "夹具非法（如循环依赖/越界 deps/空 stages）"},
        },
        "GET /jobs": "列出全部作业",
        "GET /jobs/<id>": "作业进度与最终结果（每阶段含 deps）",
        "GET /jobs/<id>/events": "运行事件记录（path: fresh | reuse | reload）",
        "GET /quota": "工作区总额度/已用/各作业归属",
        "GET /health": "健康检查",
    },
    "quota_semantics": [
        "各阶段须拿到足额工作区配额才能开始",
        "汇合阶段等待全部直接前置确认后，按其产物给出的需求之和足额申请",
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
            "deps": dbmod.Scheduler.stage_deps(st),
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


def make_handler(db_path: str):
    class Handler(BaseHTTPRequestHandler):
        server_version = "buildq/1.0"

        def log_message(self, fmt: str, *args: Any) -> None:  # 安静一点
            return

        def _send(self, code: int, payload: Any) -> None:
            body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _conn(self) -> sqlite3.Connection:
            return dbmod.connect(db_path)

        def do_GET(self) -> None:  # noqa: N802
            path = urlparse(self.path).path.rstrip("/") or "/"
            conn = self._conn()
            try:
                sched = dbmod.Scheduler(conn)
                if path == "/":
                    self._send(200, API_DOC)
                elif path == "/health":
                    self._send(200, {"ok": True})
                elif path == "/jobs":
                    self._send(200, {"jobs": [_job_to_dict(r, sched)
                                              for r in sched.list_jobs()]})
                elif path == "/quota":
                    self._send(200, sched.quota_snapshot())
                elif path.startswith("/jobs/") and path.endswith("/events"):
                    job_id = path[len("/jobs/"):-len("/events")]
                    if not sched.get_job(job_id):
                        self._send(404, {"error": "job not found"})
                        return
                    events = [dict(e) for e in sched.list_events(job_id)]
                    self._send(200, {"job_id": job_id, "events": events})
                elif path.startswith("/jobs/"):
                    job_id = path[len("/jobs/"):]
                    row = sched.get_job(job_id)
                    if not row:
                        self._send(404, {"error": "job not found"})
                        return
                    self._send(200, _job_to_dict(row, sched))
                else:
                    self._send(404, {"error": "unknown path", "docs": "/"})
            finally:
                conn.close()

        def do_POST(self) -> None:  # noqa: N802
            path = urlparse(self.path).path.rstrip("/")
            if path != "/jobs":
                self._send(404, {"error": "unknown path", "docs": "/"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                payload = json.loads(self.rfile.read(length) or b"{}")
                name = str(payload["name"])
                spec = payload["spec"]
                priority = int(payload.get("priority", 0))
                if not isinstance(spec, dict) or not spec.get("stages"):
                    raise ValueError("spec.stages 必须是非空数组")
            except Exception as exc:
                self._send(400, {"error": "invalid request: %s" % exc})
                return
            conn = self._conn()
            try:
                try:
                    job_id = dbmod.submit_job(conn, name, spec, priority=priority)
                except ValueError as exc:
                    # 循环依赖、越界引用等夹具结构错误：拒绝入队（不写任何状态）
                    self._send(400, {"error": "invalid spec: %s" % exc})
                    return
                self._send(201, {"job_id": job_id,
                                 "progress": "/jobs/%s" % job_id})
            finally:
                conn.close()

    return Handler


def serve(db_path: str, host: str, port: int, workspace_quota: int) -> None:
    conn = dbmod.connect(db_path)
    dbmod.init_db(conn, workspace_quota)
    conn.close()
    httpd = ThreadingHTTPServer((host, port), make_handler(db_path))
    print("buildq server on http://%s:%d (db=%s, workspace_quota=%d)"
          % (host, port, db_path, workspace_quota), flush=True)
    httpd.serve_forever()


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="buildq HTTP 队列服务器")
    parser.add_argument("--db", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--workspace-quota", type=int, default=16)
    args = parser.parse_args(argv)
    serve(args.db, args.host, args.port, args.workspace_quota)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
