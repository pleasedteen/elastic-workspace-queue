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


class DagInvariants(unittest.TestCase):
    """分叉/汇合（DAG）相关的调度不变量。"""

    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="buildq-dag-")
        self.conn = dbmod.connect(os.path.join(self.tmp, "q.db"))
        dbmod.init_db(self.conn, workspace_quota=20)
        self.sched = dbmod.Scheduler(self.conn, lease_ttl=30.0)

    def tearDown(self) -> None:
        self.conn.close()

    def _claim(self, worker):
        c = self.sched.claim_next_stage(worker)
        if c is not None:
            c["_worker"] = worker
            self.sched.mark_loaded(c["job_id"], c["token"], c["need"])
        return c

    def _finish(self, claim, next_need, out, workspace_used=None):
        result = {"next_need": next_need, "output_hash": out}
        if workspace_used is not None:
            result["workspace_used"] = workspace_used
        assert self.sched.complete_stage(
            claim["job_id"], claim["stage_id"], claim["token"],
            claim["fencing"], result, claim["_worker"])

    def _diamond(self):
        return {"stages": [
            {"name": "root", "workspace": 2, "artifact": {"size": 1}},
            {"name": "left", "deps": ["root"], "artifact": {"size": 1}},
            {"name": "right", "deps": [0], "artifact": {"size": 1}},
            {"name": "join", "deps": ["left", "right"], "artifact": {"size": 1}},
        ]}

    def test_cycle_and_bad_deps_rejected_at_submit(self) -> None:
        """提交即拒绝循环依赖/越界/自依赖，且不写入任何作业。"""
        bad_specs = [
            {"stages": [{"name": "a", "deps": ["b"]},
                        {"name": "b", "deps": ["a"]}]},
            {"stages": [{"name": "a", "deps": [0]}]},
            {"stages": [{"name": "a", "deps": [3]}]},
            {"stages": [{"name": "a", "deps": ["missing"]}]},
        ]
        before = len(self.sched.list_jobs())
        for spec in bad_specs:
            with self.assertRaises(ValueError):
                dbmod.submit_job(self.conn, "bad", spec)
        self.assertEqual(len(self.sched.list_jobs()), before)

    def test_fork_join_quota_is_sum_of_deps(self) -> None:
        """汇合需求 = 各直接前置产物给出的需求之和；汇合等齐前置才可领取。"""
        j = dbmod.submit_job(self.conn, "diamond", self._diamond())
        root = self._claim("w0")
        self.assertEqual(root["seq"], 0)
        self._finish(root, next_need=4, out="h0")
        # 两个分支都可领取（不同进程）
        a = self._claim("w0")
        b = self._claim("w1")
        self.assertEqual({a["seq"], b["seq"]}, {1, 2})
        # 只完成一个分支时，汇合不可领取
        self._finish(a, next_need=5, out="hA" if a["seq"] == 1 else "hB")
        self.assertIsNone(self._claim("w2"))
        # 两个都完成后，汇合 need = 5 + 6，申请前 held 已含分支存活额度
        other = b
        self._finish(other, next_need=6,
                     out="hB" if other["seq"] == 2 else "hA")
        join = self._claim("w2")
        self.assertIsNotNone(join)
        self.assertEqual(join["seq"], 3)
        self.assertEqual(join["need"], 11)
        snap = self.sched.quota_snapshot()
        self.assertLessEqual(snap["used"], snap["total"])
        self._finish(join, next_need=12, out="hJ")
        self.assertEqual(self.sched.get_job(j)["status"], dbmod.JOB_SUCCEEDED)

    def test_fork_join_reload_from_confirmed_progress(self) -> None:
        """汇合阶段所在作业交还后，接手者从已确认分支结果 reload 接续。"""
        dbmod.submit_job(self.conn, "diamond", self._diamond())
        root = self._claim("w0")
        self._finish(root, next_need=4, out="h0")
        a = self._claim("w0")
        b = self._claim("w1")
        self._finish(a, next_need=5, out="hA" if a["seq"] == 1 else "hB")
        # 分支 b 失租：阶段重新排队、租约删除
        self.conn.execute("UPDATE leases SET expires_at=? WHERE stage_id=?",
                          (time.time() - 1, b["stage_id"]))
        self.conn.commit()
        self.sched.reap_expired_leases()
        taken = self._claim("w2")
        self.assertEqual(taken["seq"], b["seq"])
        self.assertEqual(taken["path"], dbmod.PATH_RELOAD)
        self._finish(taken, next_need=6, out="hB" if b["seq"] == 2 else "hA")
        join = self._claim("w0")
        self.assertEqual(join["seq"], 3)
        self.assertEqual(join["need"], 11)
        self._finish(join, next_need=12, out="hJ")

    def test_reaping_one_branch_keeps_other_branch_lease(self) -> None:
        """一个分支失租不连坐同一作业另一分支的健康租约。"""
        dbmod.submit_job(self.conn, "diamond", self._diamond())
        root = self._claim("w0")
        self._finish(root, next_need=4, out="h0")
        a = self._claim("w0")
        b = self._claim("w1")
        self.conn.execute("UPDATE leases SET expires_at=? WHERE stage_id=?",
                          (time.time() - 1, b["stage_id"]))
        self.conn.commit()
        self.sched.reap_expired_leases()
        # a 的阶段仍是 running、租约仍有效
        stage_a = self.conn.execute(
            "SELECT status FROM stages WHERE id=?", (a["stage_id"],)).fetchone()
        self.assertEqual(stage_a["status"], dbmod.STAGE_RUNNING)
        lease_a = self.conn.execute(
            "SELECT * FROM leases WHERE stage_id=?", (a["stage_id"],)).fetchone()
        self.assertIsNotNone(lease_a)
        self.assertTrue(self.sched.heartbeat(
            a["job_id"], a["stage_id"], a["token"], a["fencing"]))

    def test_sibling_branch_workspace_counts_when_claiming_second(self) -> None:
        """领取第二条分支时，已确认但未被折叠的第一条分支工作区仍占额度。"""
        spec = {"stages": [
            {"name": "root", "workspace": 4, "artifact": {"size": 2}},
            {"name": "l", "deps": [0], "artifact": {"size": 2}},
            {"name": "r", "deps": [0], "artifact": {"size": 2}},
        ]}
        j = dbmod.submit_job(self.conn, "siblings", spec)
        root = self._claim("w0")  # need 4 → next_need 6
        self.assertEqual(root["need"], 4)
        self._finish(root, next_need=6, out="h0", workspace_used=4)
        left = self._claim("w0")  # need 6
        self.assertEqual(left["need"], 6)
        self._finish(left, next_need=8, out="hl", workspace_used=6)
        # 领取右分支时：自身需求 6 + 左分支工作区 6（workspace_used） = 12
        right = self._claim("w1")
        self.assertIsNotNone(right)
        self.assertEqual(right["need"], 6)
        self.assertEqual(self.sched.quota_snapshot()["used"], 12)
        self.assertLessEqual(self.sched.quota_snapshot()["used"], 20)

    def test_oversized_merge_stage_never_starts(self) -> None:
        """汇合阶段自身需求超过总额度时永远无法开始（容量约束，非死锁）。"""
        tmpq = 10
        conn = dbmod.connect(os.path.join(self.tmp, "small.db"))
        dbmod.init_db(conn, workspace_quota=tmpq)
        sched = dbmod.Scheduler(conn, lease_ttl=30.0)
        spec = {"stages": [
            {"name": "root", "workspace": 2, "artifact": {"size": 2}},
            {"name": "l", "deps": [0], "grow": 1, "artifact": {"size": 2}},
            {"name": "r", "deps": [0], "grow": 1, "artifact": {"size": 2}},
            {"name": "join", "deps": [1, 2], "artifact": {"size": 1}},
        ]}
        j = dbmod.submit_job(conn, "too-wide-join", spec)
        # root(need 2, next_need 4) → 分支各 need 4, next_need 7 → join 需 7+7=14 > 10
        for w, expect_need in (("w0", 2), ("w1", 4), ("w2", 4)):
            c = sched.claim_next_stage(w)
            self.assertIsNotNone(c, "应能领取阶段")
            self.assertEqual(c["need"], expect_need)
            sched.mark_loaded(j, c["token"], c["need"])
            sched.complete_stage(
                j, c["stage_id"], c["token"], c["fencing"],
                {"next_need": 7 if expect_need > 2 else 4, "output_hash": "h",
                 "workspace_used": expect_need}, w)
        self.assertIsNone(sched.claim_next_stage("w3"))
        self.assertNotEqual(sched.get_job(j)["status"], dbmod.JOB_SUCCEEDED)
        conn.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
