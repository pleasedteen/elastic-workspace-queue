"""worker 访问边界（/worker/*）的单元测试：鉴权、租约作用域、幂等、
过期拒绝、reaper 精确回收回归，以及经真实 HTTP 栈 + WorkerClient 的端到端。

运行::

    python3 -m unittest tests.test_worker_api -v
    python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from buildq import db as dbmod  # noqa: E402
from buildq import fixtures  # noqa: E402
from buildq.gateway import ApiError, WorkerAPI  # noqa: E402
from buildq.server import make_handler  # noqa: E402
from buildq.worker import WorkerClient, enroll_worker  # noqa: E402


def _spec() -> dict:
    return {"stages": [
        {"name": "s0", "workspace": 2, "grow": 1,
         "artifact": {"size": 1, "load": 32}, "sleep": 0.0},
        {"name": "s1", "grow": 0,
         "artifact": {"size": 1, "load": 32}, "sleep": 0.0},
    ]}


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _artifact_bytes(job_id: str, seq: int, prev_hash: str | None) -> tuple[dict, bytes]:
    tmp = tempfile.mkdtemp(prefix="bq-gw-test-")
    try:
        ws = os.path.join(tmp, "ws")
        need = 2 if seq == 0 else 4
        fixtures.init_workspace(ws, job_id, seq, need, prev_hash or "empty")
        result = fixtures.run_stage(_spec()["stages"][seq], job_id, seq, ws,
                                    None if seq == 0 else
                                    {"output_hash": prev_hash, "next_need": 4},
                                    simulate_sleep=False)
        with open(os.path.join(ws, fixtures.ARTIFACT_FILE), "rb") as fh:
            return result, fh.read()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


class GatewayDirectTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="buildq-gw-unit-")
        self.db_path = os.path.join(self.tmp, "q.db")
        self.art = os.path.join(self.tmp, "artifacts")
        self.conn = dbmod.connect(self.db_path)
        dbmod.init_db(self.conn, workspace_quota=10)
        self.api = WorkerAPI(self.conn, self.art, lease_ttl=30.0)
        self.secret_a = self.api.enroll("probe-a")["secret"]
        self.secret_b = self.api.enroll("probe-b")["secret"]
        self.HA = {"X-Worker-Id": "probe-a",
                    "Authorization": "Bearer " + self.secret_a}
        self.HB = {"X-Worker-Id": "probe-b",
                    "Authorization": "Bearer " + self.secret_b}

    def tearDown(self) -> None:
        self.conn.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _submit(self, name: str = "j") -> str:
        return dbmod.submit_job(self.conn, name, _spec())

    def _claim(self, api: WorkerAPI, worker: str, rid: str) -> dict:
        secret = self.secret_a if worker == "probe-a" else self.secret_b
        headers = {"X-Worker-Id": worker, "Authorization": "Bearer " + secret}
        self.assertEqual(api.authenticate(headers), worker)
        resp, _replayed = api.claim(worker, {"request_id": rid})
        self.assertIsNotNone(resp["claim"])
        return resp["claim"]

    def _complete0(self, api: WorkerAPI, worker: str, g0: dict,
                   rid: str = "c0") -> dict:
        result, art = _artifact_bytes(g0["job_id"], 0, None)
        payload = {"request_id": rid, "fencing": g0["fencing"],
                    "result": result, "artifact_b64": _b64(art)}
        resp, _ = api.complete(worker, g0["stage_id"], g0["token"], payload)
        return resp

    # -- 凭证 ---------------------------------------------------------------

    def test_enroll_and_authenticate(self) -> None:
        self.assertEqual(self.api.authenticate(self.HA), "probe-a")
        with self.assertRaises(ApiError) as cm:
            self.api.authenticate({"X-Worker-Id": "probe-a",
                                   "Authorization": "Bearer wrong"})
        self.assertEqual(cm.exception.status, 401)
        with self.assertRaises(ApiError) as cm:
            self.api.authenticate({"X-Worker-Id": "nobody",
                                   "Authorization": "Bearer x"})
        self.assertEqual(cm.exception.status, 401)
        with self.assertRaises(ApiError) as cm:
            self.api.enroll("probe-a")  # 重复注册被拒
        self.assertEqual(cm.exception.status, 409)
        with self.assertRaises(ApiError) as cm:
            self.api.enroll("bad id!")
        self.assertEqual(cm.exception.status, 400)

    # -- 幂等领取 ------------------------------------------------------------

    def test_claim_idempotent_returns_original_and_effect_once(self) -> None:
        jid = self._submit()
        payload = {"request_id": "claim-r1"}
        resp1, replayed1 = self.api.claim("probe-a", payload)
        self.assertFalse(replayed1)
        g0 = resp1["claim"]
        self.assertEqual(g0["job_id"], jid)
        self.assertEqual(g0["seq"], 0)

        resp2, replayed2 = self.api.claim("probe-a", dict(payload))
        self.assertTrue(replayed2)
        self.assertEqual(resp2["claim"]["token"], g0["token"])
        self.assertEqual(resp2["claim"]["stage_id"], g0["stage_id"])

        # 同一 request_id 换请求体 → 冲突
        with self.assertRaises(ApiError) as cm:
            self.api.claim("probe-a", {"request_id": "claim-r1", "other": 1})
        self.assertEqual(cm.exception.status, 409)

        # 调度效果只有一次：该 stage 只有一条 claim 事件 / 一条租约
        n_claims = self.conn.execute(
            "SELECT COUNT(*) c FROM events WHERE kind='stage_claimed'"
            " AND stage_id=?", (g0["stage_id"],)).fetchone()["c"]
        n_leases = self.conn.execute(
            "SELECT COUNT(*) c FROM leases WHERE stage_id=?",
            (g0["stage_id"],)).fetchone()["c"]
        n_idem = self.conn.execute(
            "SELECT COUNT(*) c FROM idempotency WHERE worker_id='probe-a'"
            " AND request_id='claim-r1'").fetchone()["c"]
        self.assertEqual((n_claims, n_leases, n_idem), (1, 1, 1))

    def test_idempotency_namespace_is_per_worker(self) -> None:
        j1 = self._submit("j1")
        j2 = self._submit("j2")
        ga = self._claim(self.api, "probe-a", "shared-rid")
        gb = self._claim(self.api, "probe-b", "shared-rid")
        self.assertEqual(ga["job_id"], j1)  # 先提交的作业归 A
        self.assertEqual(gb["job_id"], j2)  # B 的同 request_id 是独立命名空间
        self.assertNotEqual(ga["token"], gb["token"])
        # B 重放自己的键，拿到 B 的原结果，绝不是 A 的领取结果
        resp, replayed = self.api.claim("probe-b", {"request_id": "shared-rid"})
        self.assertTrue(replayed)
        self.assertEqual(resp["claim"]["token"], gb["token"])
        self.assertNotEqual(resp["claim"]["token"], ga["token"])

    # -- 构件作用域与越权 ----------------------------------------------------

    def test_artifact_reads_scoped_to_current_lease(self) -> None:
        jid = self._submit()
        g0 = self._claim(self.api, "probe-a", "c0-claim")
        self._complete0(self.api, "probe-a", g0)
        g1 = self._claim(self.api, "probe-a", "c1-claim")
        self.assertEqual(g1["seq"], 1)
        self.assertEqual(g1["path"], dbmod.PATH_RELOAD)

        _r0, art0 = _artifact_bytes(jid, 0, None)
        listing = self.api.list_artifacts("probe-a", g1["stage_id"], g1["token"])
        self.assertEqual([a["seq"] for a in listing["artifacts"]], [0])
        data, meta = self.api.read_artifact(
            "probe-a", g1["stage_id"], g1["token"], "0", fixtures.ARTIFACT_FILE)
        self.assertEqual(data, art0)
        self.assertEqual(meta["sha256"], hashlib.sha256(art0).hexdigest())

        # 不能读当前阶段自身（seq=1）
        with self.assertRaises(ApiError) as cm:
            self.api.read_artifact("probe-a", g1["stage_id"], g1["token"],
                                    "1", fixtures.ARTIFACT_FILE)
        self.assertEqual(cm.exception.code, "artifact_out_of_scope")
        # 伪造令牌
        with self.assertRaises(ApiError) as cm:
            self.api.read_artifact("probe-a", g1["stage_id"], "0" * 32,
                                    "0", fixtures.ARTIFACT_FILE)
        self.assertEqual(cm.exception.status, 403)
        # 正确令牌但不同 worker 身份
        with self.assertRaises(ApiError) as cm:
            self.api.read_artifact("probe-b", g1["stage_id"], g1["token"],
                                    "0", fixtures.ARTIFACT_FILE)
        self.assertEqual(cm.exception.status, 403)

        # 跨作业：B 完成另一个作业的 stage0；A 拿自己的令牌访问 B 的 stage_id
        jb = self._submit("other")
        gb0 = self._claim(self.api, "probe-b", "b0-claim")
        self._complete0(self.api, "probe-b", gb0, rid="b0-complete")
        with self.assertRaises(ApiError) as cm:
            self.api.read_artifact("probe-a", gb0["stage_id"], g1["token"],
                                    "0", fixtures.ARTIFACT_FILE)
        self.assertEqual(cm.exception.status, 403)
        # 路径穿越/非法序号
        with self.assertRaises(ApiError):
            self.api.read_artifact("probe-a", g1["stage_id"], g1["token"],
                                    "0", "../etc/passwd")

    # -- 过期拒绝（无后台 reaper，确定性命中 expired 分支） ------------------

    def test_expired_lease_rejects_new_reads_and_writes(self) -> None:
        fast = WorkerAPI(self.conn, self.art, lease_ttl=0.2)
        jid = self._submit("fast")
        g0 = self._claim(fast, "probe-a", "fast-r0")
        self._complete0(fast, "probe-a", g0, rid="fast-c0")
        g1 = self._claim(fast, "probe-a", "fast-r1")
        time.sleep(0.35)  # 超过 0.2s TTL；本测试没有后台 reaper，租约行仍在

        with self.assertRaises(ApiError) as cm:
            fast.read_artifact("probe-a", g1["stage_id"], g1["token"],
                                 "0", fixtures.ARTIFACT_FILE)
        self.assertEqual((cm.exception.status, cm.exception.code),
                         (403, "lease_expired"))
        with self.assertRaises(ApiError) as cm:
            fast.heartbeat("probe-a", g1["stage_id"], g1["token"], g1["fencing"])
        self.assertEqual((cm.exception.status, cm.exception.code),
                         (409, "lease_expired"))
        with self.assertRaises(ApiError) as cm:
            fast.report_loaded("probe-a", g1["stage_id"], g1["token"],
                                 g1["fencing"], 4)
        self.assertEqual(cm.exception.status, 409)
        result, art1 = _artifact_bytes(jid, 1, "h0")
        with self.assertRaises(ApiError) as cm:
            fast.complete("probe-a", g1["stage_id"], g1["token"], {
                "request_id": "fast-c1", "fencing": g1["fencing"],
                "result": result, "artifact_b64": _b64(art1)})
        self.assertEqual((cm.exception.status, cm.exception.code),
                         (409, "lease_expired"))
        # 被拒写入没有改变阶段状态
        stage = self.conn.execute("SELECT status FROM stages WHERE id=?",
                                    (g1["stage_id"],)).fetchone()
        self.assertEqual(stage["status"], dbmod.STAGE_RUNNING)

    # -- reaper 精确回收回归：过期间隙租约不得误删同作业的新租约 -------------

    def test_reaper_does_not_delete_newer_lease_of_same_job(self) -> None:
        jid = self._submit("race")
        g0 = self._claim(self.api, "probe-a", "race-r0")
        self._complete0(self.api, "probe-a", g0, rid="race-c0")
        l0 = self.conn.execute("SELECT * FROM leases WHERE stage_id=?",
                                (g0["stage_id"],)).fetchone()
        self.assertIsNotNone(l0)
        # 手工把旧的“间隙租约”（绑定已完成的 stage0）置为过期
        self.conn.execute("UPDATE leases SET expires_at=? WHERE stage_id=?",
                           (time.time() - 1, g0["stage_id"]))
        self.conn.commit()

        # 绕过 claim 的 opportunistic reap，直接走幂等领取，
        # 让 probe-b 为同一作业的 stage1 发放一条全新的 live 租约 L1
        payload = {"request_id": "race-r1-direct"}
        resp, _ = self.api._sched().claim_idempotent("probe-b",
                                                       payload["request_id"],
                                                       dbmod.canonical_request_hash(payload))
        g1 = resp["claim"]
        self.assertIsNotNone(g1)
        self.assertEqual(g1["seq"], 1)
        l1 = self.conn.execute("SELECT * FROM leases WHERE stage_id=?",
                                (g1["stage_id"],)).fetchone()
        self.assertIsNotNone(l1)
        self.assertGreater(l1["expires_at"], time.time())

        # 回收过期租约：只应删掉 L0
        n = self.api.reap()
        self.assertEqual(n, 1)
        self.assertIsNone(self.conn.execute(
            "SELECT 1 FROM leases WHERE stage_id=?", (g0["stage_id"],)).fetchone())
        still_l1 = self.conn.execute(
            "SELECT * FROM leases WHERE stage_id=?", (g1["stage_id"],)).fetchone()
        self.assertIsNotNone(still_l1, "新租约被旧间隙租约的回收误删")
        self.assertEqual(still_l1["token"], g1["token"])
        stage1 = self.conn.execute("SELECT status FROM stages WHERE id=?",
                                    (g1["stage_id"],)).fetchone()
        self.assertEqual(stage1["status"], dbmod.STAGE_RUNNING)
        alloc = self.conn.execute(
            "SELECT owner_token FROM allocations WHERE job_id=?", (jid,)).fetchone()
        self.assertEqual(alloc["owner_token"], g1["token"],
                          "新归属不应被旧租约的回收清空")
        # 新租约仍可正常续租
        self.assertTrue(self.api._sched().heartbeat(
            jid, g1["stage_id"], g1["token"], g1["fencing"]))

    # -- 确认幂等跨“网关重启”（新连接 + 新 API 实例，同一库文件） ------------

    def test_complete_replay_survives_gateway_restart(self) -> None:
        jid = self._submit("restart")
        g0 = self._claim(self.api, "probe-a", "restart-r0")
        result, art = _artifact_bytes(jid, 0, None)
        comp_payload = {"request_id": "restart-c0", "fencing": g0["fencing"],
                         "result": result, "artifact_b64": _b64(art)}
        resp1, replayed1 = self.api.complete(
            "probe-a", g0["stage_id"], g0["token"], comp_payload)
        self.assertFalse(replayed1)

        # 模拟网关重启：关闭旧连接，用同一 DB/构件目录新建连接与 API
        self.conn.close()
        conn2 = dbmod.connect(self.db_path)
        api2 = WorkerAPI(conn2, self.art, lease_ttl=30.0)
        try:
            resp_claim, replay_claim = api2.claim(
                "probe-a", {"request_id": "restart-r0"})
            self.assertTrue(replay_claim)
            self.assertEqual(resp_claim["claim"]["token"], g0["token"])
            resp_comp, replay_comp = api2.complete(
                "probe-a", g0["stage_id"], g0["token"], comp_payload)
            self.assertTrue(replay_comp)
            self.assertEqual(resp_comp, resp1)
            n_succ = conn2.execute(
                "SELECT COUNT(*) c FROM events WHERE kind='stage_succeeded'"
                " AND stage_id=?", (g0["stage_id"],)).fetchone()["c"]
            self.assertEqual(n_succ, 1)
        finally:
            conn2.close()
        # 重新打开以便 tearDown 关闭（tearDown 会再 close 一次，sqlite 允许）
        self.conn = dbmod.connect(self.db_path)


class WorkerHttpStackTests(unittest.TestCase):
    """经真实 ThreadingHTTPServer + buildq.worker.WorkerClient 跑一个作业。"""

    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="buildq-http-gw-")
        self.db_path = os.path.join(self.tmp, "q.db")
        self.art = os.path.join(self.tmp, "art")
        conn = dbmod.connect(self.db_path)
        dbmod.init_db(conn, workspace_quota=10)
        conn.close()
        self.httpd = ThreadingHTTPServer(
            ("127.0.0.1", 0), make_handler(self.db_path, self.art, lease_ttl=30.0))
        self.port = self.httpd.server_address[1]
        self.base = "http://127.0.0.1:%d" % self.port
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _post_json(self, path: str, payload: dict) -> tuple[int, dict]:
        data = json.dumps(payload).encode()
        req = urllib.request.Request(
            self.base + path, data=data,
            headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())

    def test_full_client_flow_and_http_authz(self) -> None:
        info = enroll_worker(self.base, "http-w")
        client = WorkerClient(self.base, "http-w", info["secret"])
        _st, sub = self._post_json("/jobs", {"name": "http-job", "spec": _spec()})
        jid = sub["job_id"]

        g0 = client.claim("http-claim-0")
        self.assertEqual(g0["seq"], 0)
        r0, art0 = _artifact_bytes(jid, 0, None)
        client.report_loaded(g0["stage_id"], g0["token"], g0["fencing"],
                               g0["need"], "http-loaded-0")
        client.complete_stage(g0["stage_id"], g0["token"], g0["fencing"],
                               r0, art0, None, "http-complete-0")

        g1 = client.claim("http-claim-1")
        self.assertEqual(g1["seq"], 1)
        got = client.fetch_artifact(g1["stage_id"], g1["token"], 0)
        self.assertEqual(got, art0)
        r1, art1 = _artifact_bytes(jid, 1, r0["output_hash"])
        client.complete_stage(g1["stage_id"], g1["token"], g1["fencing"],
                               r1, art1, None, "http-complete-1")

        with urllib.request.urlopen(self.base + "/jobs/%s" % jid, timeout=10) as resp:
            job = json.loads(resp.read().decode())
        self.assertEqual(job["status"], dbmod.JOB_SUCCEEDED)

        # 裸 HTTP：无租约令牌读构件 → 401/403
        req = urllib.request.Request(
            self.base + "/worker/leases/%s/artifacts/0/artifact.bin"
            % g1["stage_id"],
            headers={"X-Worker-Id": "http-w",
                      "Authorization": "Bearer " + info["secret"]})
        try:
            urllib.request.urlopen(req, timeout=10)
            self.fail("应当被拒绝")
        except urllib.error.HTTPError as exc:
            self.assertIn(exc.code, (401, 403))


if __name__ == "__main__":
    unittest.main(verbosity=2)
