"""命令行客户端：提交作业、查看进度、取结果、看运行记录与配额，以及注册 worker。

示例
----

::

    python3 -m buildq.cli submit --file job.json
    python3 -m buildq.cli list
    python3 -m buildq.cli status <job_id>
    python3 -m buildq.cli result <job_id>
    python3 -m buildq.cli events <job_id>
    python3 -m buildq.cli quota
    python3 -m buildq.cli enroll-worker --worker-id w1 --cred-file ./homes/w1/cred.json
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from typing import Any


def _request(base: str, method: str, path: str, payload: Any = None) -> Any:
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base.rstrip("/") + path, data=data,
                                 headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")
        raise SystemExit("HTTP %d: %s" % (exc.code, detail))


def _print(obj: Any) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="buildq 提交方客户端")
    parser.add_argument("--base", default="http://127.0.0.1:8080",
                        help="队列服务器地址")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_sub = sub.add_parser("submit", help="提交作业（--file 指向夹具 JSON，或 --stdin）")
    p_sub.add_argument("--file")
    p_sub.add_argument("--stdin", action="store_true")
    p_sub.add_argument("--name", default="cli-job")
    p_sub.add_argument("--priority", type=int, default=0)

    sub.add_parser("list", help="列出全部作业")

    p_status = sub.add_parser("status", help="查看作业进度")
    p_status.add_argument("job_id")

    p_result = sub.add_parser("result", help="获取最终结果（未完成会报错）")
    p_result.add_argument("job_id")

    p_events = sub.add_parser("events", help="查看运行记录（含 fresh/reuse/reload 路径）")
    p_events.add_argument("job_id")

    sub.add_parser("quota", help="查看工作区额度与归属")
    sub.add_parser("docs", help="查看接口说明")

    p_enroll = sub.add_parser("enroll-worker",
                              help="向网关注册一个 worker 并取得凭证（可选写入 0600 凭证文件）")
    p_enroll.add_argument("--worker-id", required=True)
    p_enroll.add_argument("--cred-file", default=None,
                         help="把 {worker_id, secret} 写入该文件（权限 0600），供 worker --cred-file 使用")

    args = parser.parse_args(argv)

    if args.cmd == "submit":
        if args.stdin:
            body = json.load(sys.stdin)
        else:
            if not args.file:
                raise SystemExit("需要 --file <job.json> 或 --stdin")
            with open(args.file, "r", encoding="utf-8") as fh:
                body = json.load(fh)
        spec = body.get("spec", body)  # 允许直接传 spec，或包一层 {name, spec}
        name = body.get("name", args.name)
        out = _request(args.base, "POST", "/jobs",
                       {"name": name, "priority": args.priority, "spec": spec})
        _print(out)
    elif args.cmd == "list":
        _print(_request(args.base, "GET", "/jobs"))
    elif args.cmd == "status":
        _print(_request(args.base, "GET", "/jobs/%s" % args.job_id))
    elif args.cmd == "result":
        job = _request(args.base, "GET", "/jobs/%s" % args.job_id)
        if "final_result" not in job:
            raise SystemExit("作业尚未完成，当前状态：%s" % job["status"])
        _print(job["final_result"])
    elif args.cmd == "events":
        _print(_request(args.base, "GET", "/jobs/%s/events" % args.job_id))
    elif args.cmd == "quota":
        _print(_request(args.base, "GET", "/quota"))
    elif args.cmd == "docs":
        _print(_request(args.base, "GET", "/"))
    elif args.cmd == "enroll-worker":
        info = _request(args.base, "POST", "/worker/enroll",
                        {"worker_id": args.worker_id})
        if args.cred_file:
            cred_dir = os.path.dirname(os.path.abspath(args.cred_file))
            os.makedirs(cred_dir, exist_ok=True)
            fd = os.open(args.cred_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump({"worker_id": info["worker_id"],
                            "secret": info["secret"]}, fh, indent=2)
            os.chmod(args.cred_file, 0o600)
            print("凭证已写入 %s（权限 0600）" % args.cred_file, file=sys.stderr)
        _print(info)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
