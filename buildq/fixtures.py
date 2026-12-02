"""本地构建夹具（fixture）。

夹具把一次“构建”抽象为若干阶段，每个阶段：

* ``workspace``   —— 该阶段需要的工作区额度（仅第 0 阶段在夹具里显式给出）；
* ``grow``        —— 下一阶段在本阶段产物基础上新增的工作区需求；
* ``artifact``    —— 本阶段产出的构件大小（单位）与负载字节；
* ``sleep``       —— 模拟构建耗时，便于测试观察并行与租约超时。

后续阶段的工作区需求由**上一阶段的已确认产物**决定：
``next_need = workspace_used + artifact.size + grow``。

夹具是确定性的：同样的输入链（job_id、阶段序号、上一阶段产物哈希）在“直接复用”
和“重新装载”两条路径上产出字节完全一致的构件，因此最终结果一致。
"""

from __future__ import annotations

import hashlib
import json
import os
from typing import Any

WORKSPACE_MARKER = "workspace.json"
ARTIFACT_FILE = "artifact.bin"
MANIFEST_FILE = "manifest.json"


def hash_dir(path: str) -> str:
    """对工作区内容做确定性哈希（按相对路径排序，忽略易变的 mtime）。"""
    h = hashlib.sha256()
    for root, dirs, files in os.walk(path):
        dirs.sort()
        for name in sorted(files):
            full = os.path.join(root, name)
            rel = os.path.relpath(full, path)
            h.update(rel.encode())
            h.update(b"\0")
            with open(full, "rb") as fh:
                while True:
                    chunk = fh.read(65536)
                    if not chunk:
                        break
                    h.update(chunk)
            h.update(b"\0")
    return h.hexdigest()


def _deterministic_payload(job_id: str, seq: int, load: int,
                           input_hash: str) -> bytes:
    """生成确定性构件字节：只依赖稳定输入，不含时间/PID/随机数。"""
    seed = hashlib.sha256(
        json.dumps(
            {"job": job_id, "seq": seq, "load": load, "in": input_hash},
            sort_keys=True,
        ).encode()
    ).digest()
    # 展开到 load 字节（循环填充，保持确定性且避免大内存）
    out = bytearray()
    counter = 0
    while len(out) < load:
        out.extend(hashlib.sha256(seed + counter.to_bytes(4, "big")).digest())
        counter += 1
    return bytes(out[:load])


def load_manifest(workspace_dir: str) -> dict[str, Any]:
    with open(os.path.join(workspace_dir, MANIFEST_FILE), "r", encoding="utf-8") as fh:
        return json.load(fh)


def combine_inputs(dep_results: list[dict[str, Any]]) -> str:
    """把多个直接前置产物合成一个确定性的输入哈希。

    * 没有前置（根阶段）→ ``"empty"``；
    * 单个前置 → 直接使用其 ``output_hash``（与既有的顺序夹具完全一致）；
    * 多个前置（汇合）→ 按阶段序号排序后做一次 SHA-256，因此**分支完成顺序**
      不影响结果。
    """
    if not dep_results:
        return "empty"
    ordered = sorted(dep_results, key=lambda r: int(r["seq"]))
    if len(ordered) == 1:
        return ordered[0]["output_hash"]
    blob = json.dumps(
        [{"seq": int(r["seq"]), "output_hash": r["output_hash"]} for r in ordered],
        sort_keys=True,
    )
    return hashlib.sha256(blob.encode()).hexdigest()


def init_workspace(workspace_dir: str, job_id: str, seq: int,
                   need: int, input_hash: str) -> None:
    """（重新）装载一个工作区。复用路径不会调用本函数。"""
    os.makedirs(workspace_dir, exist_ok=True)
    manifest = {
        "job_id": job_id,
        "seq": seq,
        "workspace": need,
        "input_hash": input_hash,
        "chain": [],
    }
    with open(os.path.join(workspace_dir, WORKSPACE_MARKER), "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, sort_keys=True, indent=2)


def run_stage(spec: dict[str, Any], job_id: str, seq: int,
              workspace_dir: str,
              prev_result: dict[str, Any] | list[dict[str, Any]] | None = None,
              simulate_sleep: bool = True,
              input_hash: str | None = None) -> dict[str, Any]:
    """执行一个夹具阶段，返回要写回队列的已确认阶段结果。

    ``prev_result`` 可以是单个前置结果（顺序夹具），也可以是**全部直接前置**的
    结果列表（汇合阶段）。无论工作区是沿用（reuse）还是重新装载（reload/fresh），
    本函数只依赖稳定的输入链，因此产出的 ``output_hash`` 与 ``next_need`` 完全一致。
    """
    sleep_s = float(spec.get("sleep", 0.0))
    if simulate_sleep and sleep_s > 0:
        # 可被单测 monkeypatch；保持简单直接用 time.sleep
        import time
        time.sleep(sleep_s)

    artifact_size = int(spec.get("artifact", {}).get("size", 1))
    artifact_load = int(spec.get("artifact", {}).get("load", 32))
    grow = int(spec.get("grow", 0))

    if isinstance(prev_result, list):
        dep_results = prev_result
    elif prev_result is None:
        dep_results = []
    else:
        dep_results = [prev_result]
    deps = sorted(int(r["seq"]) for r in dep_results)
    if input_hash is None:
        input_hash = combine_inputs(dep_results)
    payload = _deterministic_payload(job_id, seq, artifact_load, input_hash)
    with open(os.path.join(workspace_dir, ARTIFACT_FILE), "wb") as fh:
        fh.write(payload)

    # output_hash 只依赖稳定输入链与本阶段产物字节：无论工作区是沿用（reuse）
    # 还是重建（reload/fresh），同一作业同一阶段的哈希必然一致。
    output_hash = hashlib.sha256(
        json.dumps(
            {"job": job_id, "seq": seq, "in": input_hash,
             "payload": payload.hex(), "size": artifact_size},
            sort_keys=True,
        ).encode()
    ).hexdigest()
    # 根阶段从夹具读初始需求；其余阶段由**直接前置产物**给出的需求之和决定。
    if deps:
        workspace_used = sum(int(r["next_need"]) for r in dep_results)
    else:
        workspace_used = int(spec.get("workspace", 1))
    # 下一阶段需求由本阶段产物决定：当前占用 + 产物大小 + 额外增长
    next_need = workspace_used + artifact_size + grow

    result = {
        "seq": seq,
        "stage": spec.get("name", "stage-%d" % seq),
        "deps": deps,
        "input_hash": input_hash,
        "output_hash": output_hash,
        "artifact_size": artifact_size,
        "artifact_load": artifact_load,
        "workspace_used": workspace_used,
        "next_need": next_need,
        "workspace_hash": hash_dir(workspace_dir),
    }

    # 在工作区里维护链条清单，便于人工核对两条路径的一致性
    marker = os.path.join(workspace_dir, WORKSPACE_MARKER)
    if os.path.exists(marker):
        with open(marker, "r", encoding="utf-8") as fh:
            manifest = json.load(fh)
    else:  # 复用路径下工作区可能已被前阶段改名，做个兜底
        manifest = {"job_id": job_id, "seq": seq, "workspace": workspace_used,
                    "input_hash": input_hash, "chain": []}
    manifest["chain"].append({"seq": seq, "output_hash": output_hash})
    with open(marker, "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, sort_keys=True, indent=2)
    with open(os.path.join(workspace_dir, MANIFEST_FILE), "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, sort_keys=True, indent=2)

    return result
