"""大构件流式生成 / 单次写入 / 路径无关视图的不变量测试（无需子进程）。

运行::

    python3 -m unittest tests.test_fixtures -v
    python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
import unittest

from buildq import fixtures


def _legacy_output_hash(job_id, seq, input_hash, payload: bytes, size: int) -> str:
    """改造前的 output_hash 算法（整 payload.hex() 进 JSON 信封）。"""
    return hashlib.sha256(
        json.dumps(
            {"job": job_id, "seq": seq, "in": input_hash,
             "payload": payload.hex(), "size": size},
            sort_keys=True,
        ).encode()
    ).hexdigest()


class StreamingPayloadTests(unittest.TestCase):
    def test_chunk_stream_matches_legacy_bytes_for_odd_lengths(self) -> None:
        for load in (1, 2, 31, 32, 33, 63, 64, 65, 1000, 4096, 100003):
            legacy = fixtures._deterministic_payload("job-x", 3, load, "empty")
            streamed = b"".join(
                fixtures.iter_payload_chunks("job-x", 3, load, "empty",
                                             chunk_size=1234))
            self.assertEqual(legacy, streamed)
            self.assertEqual(len(streamed), load)

    def test_streaming_output_hash_matches_legacy_envelope(self) -> None:
        for load in (1, 33, 4096, 100000):
            payload = fixtures._deterministic_payload("job-h", 1, load, "in-hash")
            meter = fixtures.WriteMeter()
            out_hash, raw_sha, total = fixtures.hash_payload_chunks(
                "job-h", 1, "in-hash", 7,
                fixtures.iter_payload_chunks("job-h", 1, load, "in-hash"),
                meter)
            self.assertEqual(
                out_hash, _legacy_output_hash("job-h", 1, "in-hash", payload, 7))
            self.assertEqual(raw_sha, hashlib.sha256(payload).hexdigest())
            self.assertEqual(total, load)
            self.assertEqual(meter.body_bytes, load)
            self.assertEqual(meter.body_sha256, raw_sha)

    def test_run_stage_streaming_matches_legacy_result_hash(self) -> None:
        tmp = tempfile.mkdtemp(prefix="buildq-fix-")
        try:
            spec = {"name": "s0", "workspace": 2, "grow": 0,
                    "artifact": {"size": 1, "load": 5000}, "sleep": 0}
            ws = os.path.join(tmp, "ws")
            meter = fixtures.WriteMeter()
            result = fixtures.run_stage(spec, "job-u", 0, ws, None,
                                        simulate_sleep=False, meter=meter)
            with open(os.path.join(ws, fixtures.ARTIFACT_FILE), "rb") as fh:
                payload = fh.read()
            self.assertEqual(
                result["output_hash"],
                _legacy_output_hash("job-u", 0, "empty", payload, 1))
            self.assertEqual(meter.body_bytes, 5000)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class CanonicalViewEquivalenceTests(unittest.TestCase):
    """同一确认点走 reuse 式与 reload 式执行，全部结果字段必须相等。"""

    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="buildq-view-")
        self.store = os.path.join(self.tmp, "store")
        self.job = "job-view"
        self.spec0 = {"name": "s0", "workspace": 2, "grow": 0,
                      "artifact": {"size": 1, "load": 4096}, "sleep": 0}
        self.spec1 = {"name": "s1", "grow": 0,
                      "artifact": {"size": 1, "load": 7000}, "sleep": 0}

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _canonical_path(self, seq: int) -> str:
        return os.path.join(self.store, self.job, str(seq),
                             fixtures.ARTIFACT_FILE)

    def test_reuse_and_reload_produce_identical_full_result(self) -> None:
        ws_reuse = os.path.join(self.tmp, "ws-reuse")
        ws_reload = os.path.join(self.tmp, "ws-reload")
        os.makedirs(ws_reuse, exist_ok=True)
        os.makedirs(ws_reload, exist_ok=True)

        # 确认点 seq=0（两条路径共用的已确认前序）
        p0 = self._canonical_path(0)
        r0 = fixtures.run_stage(self.spec0, self.job, 0, ws_reuse, None,
                                simulate_sleep=False, artifact_path=p0, chain=[])
        chain0 = [{"seq": 0, "output_hash": r0["output_hash"],
                   "artifact_path": p0}]
        p1 = self._canonical_path(1)

        # 路径 1：reuse —— 沿用 seq0 的工作区目录
        m_reuse = fixtures.WriteMeter()
        r_reuse = fixtures.run_stage(
            self.spec1, self.job, 1, ws_reuse, r0, simulate_sleep=False,
            artifact_path=p1, prev_artifact_path=p0, chain=chain0, meter=m_reuse)

        # 路径 2：reload —— 全新工作区骨架后重建确定性视图
        fixtures.init_workspace(ws_reload, self.job, 1,
                                r0["next_need"], r0["output_hash"])
        m_reload = fixtures.WriteMeter()
        r_reload = fixtures.run_stage(
            self.spec1, self.job, 1, ws_reload, r0, simulate_sleep=False,
            artifact_path=p1, prev_artifact_path=p0, chain=chain0, meter=m_reload)

        self.assertEqual(r_reuse, r_reload)
        self.assertEqual(set(r_reuse), {
            "seq", "stage", "input_hash", "output_hash", "artifact_size",
            "artifact_load", "workspace_used", "next_need", "workspace_hash"})
        self.assertEqual(m_reuse.body_bytes, 7000)
        self.assertEqual(m_reload.body_bytes, 7000)
        self.assertEqual(m_reuse.prev_bytes, 4096)
        self.assertEqual(m_reload.prev_bytes, 4096)
        # 视图里的构件是 canonical 文件的硬链接，不产生正文副本
        self.assertEqual(
            os.stat(os.path.join(ws_reuse, fixtures.VIEW_ARTIFACTS_DIR,
                                 "stage-0.bin")).st_ino,
            os.stat(p0).st_ino)
        self.assertEqual(
            os.stat(os.path.join(ws_reload, fixtures.VIEW_ARTIFACTS_DIR,
                                 "stage-1.bin")).st_ino,
            os.stat(p1).st_ino)
        # 没有临时文件残留
        leftovers = [n for n in os.listdir(os.path.dirname(p1))
                     if n.startswith(".artifact-")]
        self.assertEqual(leftovers, [])

    def test_current_stage_write_does_not_touch_prev_confirmed_file(self) -> None:
        ws = os.path.join(self.tmp, "ws")
        os.makedirs(ws, exist_ok=True)
        p0 = self._canonical_path(0)
        r0 = fixtures.run_stage(self.spec0, self.job, 0, ws, None,
                                simulate_sleep=False, artifact_path=p0, chain=[])
        before = os.stat(p0)
        with open(p0, "rb") as fh:
            p0_bytes = fh.read()
        p1 = self._canonical_path(1)
        fixtures.run_stage(
            self.spec1, self.job, 1, ws, r0, simulate_sleep=False,
            artifact_path=p1, prev_artifact_path=p0,
            chain=[{"seq": 0, "output_hash": r0["output_hash"],
                    "artifact_path": p0}])
        after = os.stat(p0)
        self.assertEqual(before.st_ino, after.st_ino)
        with open(p0, "rb") as fh:
            self.assertEqual(fh.read(), p0_bytes)


if __name__ == "__main__":
    unittest.main(verbosity=2)
