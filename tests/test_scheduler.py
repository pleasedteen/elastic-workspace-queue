"""调度器不变量的轻量单元测试（无需启动子进程）。

运行::

    python3 -m unittest tests.test_scheduler -v
"""

from __future__ import annotations

import os
import tempfile
import time
import unittest

from buildq import db as dbmod


def _spec(workspace0, grows, sleeps=None):
    """构造多阶段夹具。

    workspace0: 第 0 阶段的工作区需求；
    grows:      每个阶段之后的增长列表，其长度即阶段数
                （阶段 i 的需求由上一阶段产物决定，不在此显式给出）。
    """
    n = len(grows)
    sleeps = sleeps or [0.0] * n
    return {"stages": [
        {
            "name": "s%d" % i,
            "workspace": workspace0,
            "grow": grows[i],
            "artifact": {"size": 1, "load": 16},
            "sleep": sleeps[i],
        }
        for i in range(n)
    ]}


def _finish(sched, claim, result):
    """用 claim 自带的有效租约确认阶段结果（失败立即报错）。"""
    ok = sched.complete_stage(
        claim["job_id"], claim["stage_id"], claim["token"],
        claim["fencing"], result, claim["_worker"])
    assert ok, "complete_stage 被拒绝：%s" % claim
    return ok


class SchedulerInvariants(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="buildq-unit-")
        self.conn = dbmod.connect(os.path.join(self.tmp, "q.db"))
        dbmod.init_db(self.conn, workspace_quota=10)
        self.sched = dbmod.Scheduler(self.conn, lease_ttl=30.0)

    def tearDown(self) -> None:
        self.conn.close()

    def _claim(self, worker):
        c = self.sched.claim_next_stage(worker)
        if c is not None:
            c["_worker"] = worker
        return c

    def test_oversized_single_stage_never_runs(self) -> None:
        """单独一个阶段就超过总额度时，队列不能发放租约，作业保持排队。"""
        job_id = dbmod.submit_job(self.conn, "too-big", _spec(12, [0]))
        self.assertIsNone(self._claim("w1"))
        self.assertEqual(self.sched.get_job(job_id)["status"], dbmod.JOB_QUEUED)
        self.assertEqual(self.sched.quota_snapshot()["used"], 0)

    def test_waiting_quota_counts_against_total(self) -> None:
        """等待扩容时已留用的额度必须计入总额度。"""
        j1 = dbmod.submit_job(self.conn, "j1", _spec(4, [1, 1]))
        j2 = dbmod.submit_job(self.conn, "j2", _spec(4, [1, 1]))
        c1 = self._claim("w1")
        c2 = self._claim("w2")
        self.assertEqual({c1["job_id"], c2["job_id"]}, {j1, j2})
        snap = self.sched.quota_snapshot()
        self.assertEqual(snap["used"], 8)
        self.assertEqual(snap["free"], 2)

    def test_deadlock_bust_and_progress(self) -> None:
        """扩容互等时受害者交还额度，另一作业扩容，最终两作业都能跑完。"""
        j1 = dbmod.submit_job(self.conn, "j1", _spec(4, [2, 2]))  # 阶段1需 7
        j2 = dbmod.submit_job(self.conn, "j2", _spec(4, [2, 2]))
        c1 = self._claim("w1")
        c2 = self._claim("w2")
        for c in (c1, c2):
            self.sched.mark_loaded(c["job_id"], c["token"], c["need"])
            self.assertTrue(_finish(self.sched, c,
                                    {"next_need": 7, "output_hash": "x"}))
        # held=4/4，free=2，两者都要 7 → 死锁；claim 触发回收并发放
        nxt = self._claim("w1")
        self.assertIsNotNone(nxt)
        self.assertEqual(nxt["need"], 7)
        snap = self.sched.quota_snapshot()
        self.assertLessEqual(snap["used"], 10)
        held = {a["job_id"]: a["held"] for a in snap["allocations"]}
        self.assertIn(0, (held[j1], held[j2]))
        self.assertIn(7, (held[j1], held[j2]))

        self.sched.mark_loaded(nxt["job_id"], nxt["token"], 7)
        self.assertTrue(_finish(self.sched, nxt,
                                {"next_need": 8, "output_hash": "y"}))
        # 受害者由另一个进程重新装载接续（真实接手势态）
        last = self._claim("w3")
        self.assertIsNotNone(last)
        self.assertEqual(last["path"], dbmod.PATH_RELOAD)
        self.sched.mark_loaded(last["job_id"], last["token"], last["need"])
        self.assertTrue(_finish(self.sched, last,
                                {"next_need": 9, "output_hash": "z"}))
        for j in (j1, j2):
            self.assertEqual(self.sched.get_job(j)["status"],
                             dbmod.JOB_SUCCEEDED)

    def test_stale_lease_blocks_writes_and_allows_takeover(self) -> None:
        """租约失效后旧持有者的写入被拒，新进程可从确认点 reload 接手。"""
        j = dbmod.submit_job(self.conn, "j",
                             _spec(2, [1, 1, 0], [0.0, 0.0, 0.0]))
        c = self._claim("old-worker")
        self.assertEqual(c["path"], dbmod.PATH_FRESH)
        self.sched.mark_loaded(j, c["token"], 2)
        self.assertTrue(_finish(self.sched, c,
                                {"next_need": 4, "output_hash": "h0"}))
        # 同进程沿用工作区进入下一阶段（reuse）
        nxt = self._claim("old-worker")
        self.assertEqual(nxt["path"], dbmod.PATH_REUSE)
        # 模拟租约过期
        self.conn.execute("UPDATE leases SET expires_at=? WHERE stage_id=?",
                          (time.time() - 1, nxt["stage_id"]))
        self.conn.commit()
        self.assertFalse(self.sched.heartbeat(
            j, nxt["stage_id"], nxt["token"], nxt["fencing"]))
        self.assertEqual(self.sched.reap_expired_leases(), 1)

        taken = self._claim("new-worker")
        self.assertIsNotNone(taken)
        self.assertEqual(taken["seq"], 1)
        self.assertEqual(taken["path"], dbmod.PATH_RELOAD)
        # 旧 token 的写入必须被拒（fencing/token 校验）
        self.assertFalse(self.sched.complete_stage(
            j, nxt["stage_id"], nxt["token"], nxt["fencing"],
            {"next_need": 5, "output_hash": "stale"}, "old-worker"))
        # 新租约持有者确认成功，作业继续
        self.sched.mark_loaded(j, taken["token"], taken["need"])
        self.assertTrue(self.sched.complete_stage(
            j, taken["stage_id"], taken["token"], taken["fencing"],
            {"next_need": 5, "output_hash": "h1"}, "new-worker"))

    def test_quota_never_exceeds_total_under_contention(self) -> None:
        """随机争抢下，held 总和任何时候都不得超过总额度。"""
        for k in range(4):
            dbmod.submit_job(self.conn, "j%d" % k, _spec(3, [3, 3]))
        claims = []
        for w in range(4):
            c = self._claim("w%d" % w)
            if c is not None:
                claims.append(c)
            self.assertLessEqual(self.sched.quota_snapshot()["used"], 10)
        # 10 总额度下最多 3 个需 3 的阶段并行
        self.assertEqual(len(claims), 3)
        for c in claims:
            self.sched.mark_loaded(c["job_id"], c["token"], c["need"])
            _finish(self.sched, c, {"next_need": 7, "output_hash": "h"})
        # 全部想要 7 → 反复死锁解除，直到每个作业都被处理
        seen = set()
        for round_ in range(12):
            c = self._claim("rescue-%d" % round_)
            if c is None:
                break
            self.assertLessEqual(self.sched.quota_snapshot()["used"], 10)
            self.sched.mark_loaded(c["job_id"], c["token"], c["need"])
            _finish(self.sched, c, {"next_need": 8, "output_hash": "h2"})
            seen.add(c["job_id"])
        self.assertEqual(len(seen), 4)


if __name__ == "__main__":
    unittest.main(verbosity=2)
