"""本地构建夹具（fixture）。

夹具把一次“构建”抽象为若干阶段，每个阶段：

* ``workspace``   —— 该阶段需要的工作区额度（仅第 0 阶段在夹具里显式给出）；
* ``grow``        —— 下一阶段在本阶段产物基础上新增的工作区需求；
* ``artifact``    —— 本阶段产出的构件大小（单位）与负载字节；
* ``sleep``       —— 模拟构建耗时，便于测试观察并行与租约超时。

后续阶段的工作区需求由**上一阶段的已确认产物**决定：
``next_need = workspace_used + artifact.size + grow``。

确定性与字节格式
================

夹具是确定性的：同样的输入链（job_id、阶段序号、上一阶段产物哈希）在“直接复用”
和“重新装载”两条路径上产出**字节完全一致**的构件，因此最终结果一致。

大构件（例如每阶段 48 MiB）下，本模块的生成、哈希与写盘全部**分块流式**进行：

* 不再把整个载荷拼成 ``bytes``，也不再构造 ``payload.hex()`` 这种 2 倍长字符串
  参与哈希——``output_hash`` 以等价的流式 JSON 信封逐块计算，值与旧实现完全相同；
* 每个阶段的构件正文只写入 canonical 存储
  ``artifacts/<job_id>/<seq>/artifact.bin`` 一次：先写同目录临时文件，
  fsync 后原子 ``os.replace`` 发布，再 fsync 目录；该发布发生在队列确认
  （``complete_stage`` 提交）**之前**，所以阶段一旦确认，任何进程（包括立即被
  SIGKILL 的原进程之外的新进程）都能读到完整构件；
* 工作区 ``jobs/<job_id>/ws`` 只是一个**与路径无关的确定性视图**：清单文件写同一份
  完整链条，构件以硬链接（不复制正文）呈现为 ``artifacts/stage-<seq>.bin`` 与
  当前阶段的 ``artifact.bin``。reuse 与 reload 最终看到的相对路径和字节完全一致，
  因而 ``workspace_hash`` 等全部结果字段在两条路径上相等；
* 任一阶段（无论 fresh/reuse/reload）都会流式读取**直接前一阶段已确认的构件文件**
  作为输入校验；当前阶段只写自己序号的 canonical 路径，绝不会改动前一阶段文件。
"""

from __future__ import annotations

import binascii
import hashlib
import json
import os
import shutil
import tempfile
from typing import Any, Iterator, Optional

WORKSPACE_MARKER = "workspace.json"
ARTIFACT_FILE = "artifact.bin"
MANIFEST_FILE = "manifest.json"
# 工作区视图内，各阶段构件的统一相对目录（硬链接到 canonical 存储）
VIEW_ARTIFACTS_DIR = "artifacts"

# 流式分块大小：1 MiB。常驻内存与块大小同阶，与构件总大小无关。
PAYLOAD_CHUNK = 1 << 20


class WriteMeter:
    """一次阶段执行的正文读写计量（供 worker 写入运行记录 / 验证脚本核对）。"""

    def __init__(self) -> None:
        self.body_bytes: int = 0          # 本阶段写出的构件正文字节数（应 == load）
        self.write_calls: int = 0         # 对输出文件的分块 write 次数
        self.body_sha256: Optional[str] = None   # 本阶段构件正文的原始 SHA-256
        self.prev_bytes: int = 0          # 读取的直接前一阶段确认构件字节数
        self.prev_sha256: Optional[str] = None   # 前一阶段构件的原始 SHA-256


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


def _payload_seed(job_id: str, seq: int, load: int, input_hash: str) -> bytes:
    """确定性载荷的种子（只依赖稳定输入）。"""
    return hashlib.sha256(
        json.dumps(
            {"job": job_id, "seq": seq, "load": load, "in": input_hash},
            sort_keys=True,
        ).encode()
    ).digest()


def iter_payload_chunks(job_id: str, seq: int, load: int, input_hash: str,
                        chunk_size: int = PAYLOAD_CHUNK) -> Iterator[bytes]:
    """按旧格式逐块产出确定性构件字节。

    字节格式与历史实现严格一致：载荷是
    ``D_c = SHA256(seed + c.to_bytes(4, "big"))``（每块 32 字节，c 从 0 开始）
    的顺序拼接，取前 ``load`` 字节。这里只把拼接结果按 ``chunk_size`` 切块输出，
    调用方无需持有整个构件。
    """
    seed = _payload_seed(job_id, seq, load, input_hash)
    produced = 0
    counter = 0
    buf = bytearray()
    while produced < load:
        block = hashlib.sha256(
            seed + counter.to_bytes(4, "big")).digest()
        counter += 1
        take = min(len(block), load - produced)
        buf.extend(block[:take])
        produced += take
        while len(buf) >= chunk_size:
            yield bytes(buf[:chunk_size])
            del buf[:chunk_size]
    if buf:
        yield bytes(buf)


def _deterministic_payload(job_id: str, seq: int, load: int,
                           input_hash: str) -> bytes:
    """生成确定性构件字节（保留的兼容助手；大构件的生产路径改用流式分块）。"""
    return b"".join(iter_payload_chunks(job_id, seq, load, input_hash,
                                       chunk_size=max(load, 1)))


def _envelope_prefix(job_id: str, seq: int, input_hash: str,
                     artifact_size: int) -> hashlib._Hash:
    """构造旧版 output_hash 的 JSON 信封哈希器（流式喂 payload hex）。

    等价于 ``json.dumps({"job":..., "seq":..., "in":...,
    "payload": <hex>, "size":...}, sort_keys=True)`` 的字节流。
    这些字段全为 ASCII，默认 ``ensure_ascii`` 与默认分隔符下手工拼接逐字节一致。
    """
    h = hashlib.sha256()
    h.update(b'{"in": ')
    h.update(json.dumps(input_hash).encode("ascii"))
    h.update(b', "job": ')
    h.update(json.dumps(job_id).encode("ascii"))
    h.update(b', "payload": "')
    return h


def _envelope_suffix(h: hashlib._Hash, seq: int, artifact_size: int) -> str:
    h.update(b'", "seq": ')
    h.update(str(int(seq)).encode("ascii"))
    h.update(b', "size": ')
    h.update(str(int(artifact_size)).encode("ascii"))
    h.update(b'}')
    return h.hexdigest()


def hash_payload_chunks(job_id: str, seq: int, input_hash: str,
                        artifact_size: int,
                        chunks: Iterator[bytes],
                        meter: Optional[WriteMeter] = None
                        ) -> tuple[str, str, int]:
    """对已分块的载荷计算流式 ``output_hash`` 与构件原始 SHA-256。

    与旧实现 ``output_hash = SHA256(json.dumps(..., "payload":
    payload.hex(), sort_keys=True))`` 得到相同摘要，但不物化整个 hex 字符串。
    返回 ``(output_hash, raw_sha256, total_bytes)``。
    """
    envelope = _envelope_prefix(job_id, seq, input_hash, artifact_size)
    raw = hashlib.sha256()
    total = 0
    calls = 0
    for chunk in chunks:
        envelope.update(binascii.hexlify(chunk))
        raw.update(chunk)
        total += len(chunk)
        calls += 1
    output_hash = _envelope_suffix(envelope, seq, artifact_size)
    if meter is not None:
        meter.body_bytes = total
        meter.write_calls = calls
        meter.body_sha256 = raw.hexdigest()
    return output_hash, raw.hexdigest(), total


def stream_stage_body(fh: Any, job_id: str, seq: int, load: int,
                      input_hash: str, artifact_size: int,
                      meter: WriteMeter) -> str:
    """单遍流式生成构件：分块写入 ``fh``，同时计算 output_hash/原始哈希。"""
    envelope = _envelope_prefix(job_id, seq, input_hash, artifact_size)
    raw = hashlib.sha256()
    total = 0
    calls = 0
    for chunk in iter_payload_chunks(job_id, seq, load, input_hash):
        fh.write(chunk)
        calls += 1
        envelope.update(binascii.hexlify(chunk))
        raw.update(chunk)
        total += len(chunk)
    output_hash = _envelope_suffix(envelope, seq, artifact_size)
    meter.body_bytes = total
    meter.write_calls = calls
    meter.body_sha256 = raw.hexdigest()
    return output_hash


def _fsync_dir(path: str) -> None:
    """fsync 目录，保证原子改名落盘（Linux 上有效；其他平台静默跳过）。"""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def publish_artifact_streaming(final_path: str, job_id: str, seq: int,
                               load: int, input_hash: str,
                               artifact_size: int,
                               meter: WriteMeter) -> str:
    """把确定性构件流式写入 ``final_path`` 并原子发布。

    先写同目录唯一临时文件（分块生成 + 边写边算哈希），fsync 文件后
    ``os.replace`` 到最终路径，再 fsync 目录。最终路径在任何时刻要么不存在、
    要么是一份完整构件；队列确认事务提交后该路径必然可读。返回 ``output_hash``。
    """
    directory = os.path.dirname(os.path.abspath(final_path))
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(
        dir=directory, prefix=".artifact-", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as fh:
            output_hash = stream_stage_body(
                fh, job_id, seq, load, input_hash, artifact_size, meter)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, final_path)
        _fsync_dir(directory)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise
    return output_hash


def write_artifact_to_file(out_path: str, job_id: str, seq: int, load: int,
                           input_hash: str, artifact_size: int,
                           meter: WriteMeter, *, atomic: bool = False) -> str:
    """流式生成构件并写入 ``out_path``，同时计算 output_hash。

    ``atomic=True`` 时走临时文件 + 原子改名（canonical 存储使用）；
    ``atomic=False`` 时直接写目标文件（独立期望计算等兼容场景）。
    """
    if atomic:
        return publish_artifact_streaming(
            out_path, job_id, seq, load, input_hash, artifact_size, meter)
    parent = os.path.dirname(os.path.abspath(out_path))
    os.makedirs(parent, exist_ok=True)
    with open(out_path, "wb") as fh:
        return stream_stage_body(
            fh, job_id, seq, load, input_hash, artifact_size, meter)


def read_confirmed_prev(prev_path: str, prev_result: dict[str, Any],
                        meter: WriteMeter) -> None:
    """流式读取直接前一阶段的已确认构件文件并校验长度。

    复用与重装路径都必须经过这里：当前阶段只读取前一阶段的 canonical 文件，
    不打开其写句柄，更不会改动它。
    """
    h = hashlib.sha256()
    total = 0
    with open(prev_path, "rb") as fh:
        while True:
            chunk = fh.read(PAYLOAD_CHUNK)
            if not chunk:
                break
            h.update(chunk)
            total += len(chunk)
    meter.prev_bytes = total
    meter.prev_sha256 = h.hexdigest()
    expected_load = prev_result.get("artifact_load")
    if expected_load is not None and total != int(expected_load):
        raise RuntimeError(
            "直接前一阶段确认构件长度不符：%s 实际 %d 字节，确认结果记录 %s"
            % (prev_path, total, expected_load))


def _link_or_copy(src: str, dst: str) -> None:
    """在同一工作区根下用硬链接呈现 canonical 构件（不复制正文）；

    跨文件系统等极端情况下退回复制，保证视图可用。
    """
    try:
        os.link(src, dst)
        return
    except OSError:
        shutil.copyfile(src, dst)


def build_canonical_view(workspace_dir: str, job_id: str, seq: int,
                          workspace_used: int, input_hash: str,
                          chain: list[dict[str, Any]],
                          current_output_hash: str,
                          current_artifact_path: str) -> None:
    """把工作区整理成与执行路径无关的确定性视图。

    ``chain`` 是**此前已确认**阶段的列表，每项形如
    ``{"seq": int, "output_hash": str, "artifact_path": <canonical 路径>}``。
    本函数写入统一的清单（``workspace.json`` 与 ``manifest.json`` 同内容），
    并把链条上每个 canonical 构件硬链接到
    ``artifacts/stage-<seq>.bin``，当前阶段构件另链接为顶层 ``artifact.bin``。

    无论调用方是 reuse（沿用旧 ws）还是 reload（全新重建 ws），最终目录的
    相对路径集合与文件字节完全相同。
    """
    os.makedirs(workspace_dir, exist_ok=True)
    view_dir = os.path.join(workspace_dir, VIEW_ARTIFACTS_DIR)
    if os.path.isdir(view_dir):
        shutil.rmtree(view_dir)
    os.makedirs(view_dir, exist_ok=True)

    entries = list(chain)
    entries.append({
        "seq": seq,
        "output_hash": current_output_hash,
        "artifact_path": current_artifact_path,
    })
    manifest = {
        "job_id": job_id,
        "seq": seq,
        "workspace": workspace_used,
        "input_hash": input_hash,
        "chain": [{"seq": int(e["seq"]), "output_hash": e["output_hash"]}
                  for e in entries],
    }
    blob = json.dumps(manifest, sort_keys=True, indent=2).encode("utf-8")
    for name in (WORKSPACE_MARKER, MANIFEST_FILE):
        marker_path = os.path.join(workspace_dir, name)
        with open(marker_path, "wb") as fh:
            fh.write(blob)
            fh.flush()
            os.fsync(fh.fileno())

    for entry in entries:
        seq_i = int(entry["seq"])
        dst = os.path.join(view_dir, "stage-%d.bin" % seq_i)
        _link_or_copy(entry["artifact_path"], dst)

    current_link = os.path.join(workspace_dir, ARTIFACT_FILE)
    if os.path.lexists(current_link):
        os.unlink(current_link)
    _link_or_copy(current_artifact_path, current_link)


def load_manifest(workspace_dir: str) -> dict[str, Any]:
    with open(os.path.join(workspace_dir, MANIFEST_FILE), "r", encoding="utf-8") as fh:
        return json.load(fh)


def init_workspace(workspace_dir: str, job_id: str, seq: int,
                   need: int, input_hash: str) -> None:
    """（重新）装载一个工作区的初始标记。复用路径不会调用本函数重建目录。"""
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


def _update_legacy_marker(workspace_dir: str, job_id: str, seq: int,
                          workspace_used: int, input_hash: str,
                          output_hash: str) -> None:
    """旧版工作区清单维护：在已有标记上追加本阶段链条（独立期望计算使用）。"""
    marker = os.path.join(workspace_dir, WORKSPACE_MARKER)
    if os.path.exists(marker):
        with open(marker, "r", encoding="utf-8") as fh:
            manifest = json.load(fh)
    else:  # 复用路径下工作区可能已被前阶段改名，做个兜底
        manifest = {"job_id": job_id, "seq": seq, "workspace": workspace_used,
                    "input_hash": input_hash, "chain": []}
    manifest["chain"].append({"seq": seq, "output_hash": output_hash})
    blob = json.dumps(manifest, sort_keys=True, indent=2)
    with open(marker, "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, sort_keys=True, indent=2)
    with open(os.path.join(workspace_dir, MANIFEST_FILE), "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, sort_keys=True, indent=2)


def run_stage(spec: dict[str, Any], job_id: str, seq: int,
              workspace_dir: str, prev_result: dict[str, Any] | None,
              simulate_sleep: bool = True, *,
              artifact_path: Optional[str] = None,
              prev_artifact_path: Optional[str] = None,
              chain: Optional[list[dict[str, Any]]] = None,
              meter: Optional[WriteMeter] = None) -> dict[str, Any]:
    """执行一个夹具阶段，返回要写回队列的已确认阶段结果。

    无论工作区是沿用（reuse）还是重新装载（reload/fresh），本函数只依赖稳定的
    输入链，因此两条路径产出的 ``output_hash`` 与 ``next_need`` 完全一致。

    大构件/生产路径（worker 使用）：

    * 传入 ``artifact_path`` —— 构件正文直接流式原子发布到该 canonical 路径
      （每个阶段正文仅此一份；确认前已落盘）；
    * 传入 ``prev_artifact_path`` —— 流式读取直接前一阶段的确认构件；
    * 传入 ``chain`` —— 用 :func:`build_canonical_view` 生成与路径无关的
      确定性工作区视图，使 ``workspace_hash`` 在 reuse/reload 下也相等；
    * 传入 ``meter`` —— 回收正文字节数/读取字节数/原始哈希等计量。

    不传这些参数时保持历史行为（正文写 ``<workspace>/artifact.bin``、
    清单追加链条），供独立期望计算与既有测试使用。
    """
    sleep_s = float(spec.get("sleep", 0.0))
    if simulate_sleep and sleep_s > 0:
        # 可被单测 monkeypatch；保持简单直接用 time.sleep
        import time
        time.sleep(sleep_s)

    artifact_size = int(spec.get("artifact", {}).get("size", 1))
    artifact_load = int(spec.get("artifact", {}).get("load", 32))
    grow = int(spec.get("grow", 0))

    if meter is None:
        meter = WriteMeter()

    input_hash = prev_result["output_hash"] if prev_result else "empty"

    # 复用与重装都读取直接前一阶段已确认的构件文件（只读，绝不改写）。
    if seq > 0 and prev_artifact_path:
        read_confirmed_prev(prev_artifact_path, prev_result or {}, meter)

    if artifact_path is not None:
        # 生产路径：流式生成 → 临时文件 → fsync → 原子发布到 canonical 位置。
        output_hash = write_artifact_to_file(
            artifact_path, job_id, seq, artifact_load, input_hash,
            artifact_size, meter, atomic=True)
        current_body_path = artifact_path
    else:
        # 兼容路径：直接写工作区内的 artifact.bin（同样流式、同样哈希格式）。
        current_body_path = os.path.join(workspace_dir, ARTIFACT_FILE)
        output_hash = write_artifact_to_file(
            current_body_path, job_id, seq, artifact_load, input_hash,
            artifact_size, meter, atomic=False)

    workspace_used = int(prev_result["next_need"]) if prev_result else int(
        spec.get("workspace", 1))
    # 下一阶段需求由本阶段产物决定：当前占用 + 产物大小 + 额外增长
    next_need = workspace_used + artifact_size + grow

    if chain is not None:
        # 生产路径：重建与执行路径无关的确定性视图（硬链接，不复制正文）。
        build_canonical_view(
            workspace_dir, job_id, seq, workspace_used, input_hash,
            chain, output_hash, current_body_path)
    else:
        _update_legacy_marker(
            workspace_dir, job_id, seq, workspace_used, input_hash,
            output_hash)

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
    # 计量挂在 meter 上由调用方取用；结果字段保持历史集合不变。
    return result
