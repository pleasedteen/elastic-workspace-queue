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


def init_workspace(workspace_dir: str, job_id: str, seq: int,
                   need: int, input_hash: str,
                   chain: list[dict[str, Any]] | None = None,
                   prev_result: dict[str, Any] | None = None) -> None:
    """（重新）装载一个工作区。复用路径不会调用本函数。

    ``chain`` 给出此前所有已确认阶段的链条（reload 时按已确认产物重建）。
    对 seq>0，初始清单先停在“上一阶段结束时”的状态，与一路 reuse 下来的
    工作区完全同构：``seq``/``workspace``/``input_hash`` 取上一阶段结果，
    ``chain`` 不含当前阶段；当前阶段的推进统一由 :func:`run_stage` 完成。
    """
    os.makedirs(workspace_dir, exist_ok=True)
    chain = list(chain or [])
    if seq > 0 and prev_result is not None:
        manifest = {
            "job_id": job_id,
            "seq": seq - 1,
            "workspace": int(prev_result["workspace_used"]),
            "input_hash": prev_result["input_hash"],
            "chain": chain,
        }
    else:
        manifest = {
            "job_id": job_id,
            "seq": seq,
            "workspace": need,
            "input_hash": input_hash,
            "chain": chain,
        }
    with open(os.path.join(workspace_dir, WORKSPACE_MARKER), "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, sort_keys=True, indent=2)
    # reuse 工作区在上一阶段结束时同时留有 workspace.json 与 manifest.json
    # （二者内容相同）；reload 重建时也落一份相同的初始清单，保证两条路径
    # 在本阶段运行之前的文件树逐字节一致。
    with open(os.path.join(workspace_dir, MANIFEST_FILE), "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, sort_keys=True, indent=2)


def run_stage(spec: dict[str, Any], job_id: str, seq: int,
              workspace_dir: str, prev_result: dict[str, Any] | None,
              simulate_sleep: bool = True) -> dict[str, Any]:
    """执行一个夹具阶段，返回要写回队列的已确认阶段结果。

    无论工作区是沿用（reuse）还是重新装载（reload/fresh），本函数只依赖稳定的
    输入链，因此两条路径产出的 ``output_hash`` 与 ``next_need`` 完全一致。
    """
    sleep_s = float(spec.get("sleep", 0.0))
    if simulate_sleep and sleep_s > 0:
        # 可被单测 monkeypatch；保持简单直接用 time.sleep
        import time
        time.sleep(sleep_s)

    artifact_size = int(spec.get("artifact", {}).get("size", 1))
    artifact_load = int(spec.get("artifact", {}).get("load", 32))
    grow = int(spec.get("grow", 0))

    input_hash = prev_result["output_hash"] if prev_result else "empty"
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
    workspace_used = int(prev_result["next_need"]) if prev_result else int(
        spec.get("workspace", 1))
    # 下一阶段需求由本阶段产物决定：当前占用 + 产物大小 + 额外增长
    next_need = workspace_used + artifact_size + grow

    result = {
        "seq": seq,
        "stage": spec.get("name", "stage-%d" % seq),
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
    # 刷新所有“稳定状态”字段：reuse 进入下一阶段时 seq/workspace/input_hash
    # 也必须前进到当前阶段，保证与 reload 重建出的工作区逐字节一致。
    manifest["job_id"] = job_id
    manifest["seq"] = seq
    manifest["workspace"] = workspace_used
    manifest["input_hash"] = input_hash
    manifest["chain"].append({"seq": seq, "output_hash": output_hash})
    with open(marker, "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, sort_keys=True, indent=2)
    with open(os.path.join(workspace_dir, MANIFEST_FILE), "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, sort_keys=True, indent=2)

    return result
