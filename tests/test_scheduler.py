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


def _drain_cleanups(sched, worker="cleaner"):
    """同步完成全部待清理任务（模拟清理线程的物理删除 + 额度归还）。

    返回被完成的清理任务列表（含 reason、amount）。
    """
    done = []
    while True:
        task = sched.claim_cleanup(worker)
        if task is None:
            return done
        assert sched.complete_cleanup(task["cleanup_id"], task["token"], worker)
        done.append(task)


class SchedulerInvariants(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="buildq-unit-")
        self.conn = dbmod.connect(os.path.join(self.tmp, "q.db"))
        dbmod.init_db(self.conn, workspace_quota=10)
        self.sched = dbmod.Scheduler(self.conn, lease_ttl=30.0, cleanup_ttl=30.0)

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

    def test_deadlock_bust_enqueues_cleanup_and_keeps_quota(self) -> None:
        """扩容互等时受害者登记清理任务；清理完成前额度不释放，完成后才释放。"""
        j1 = dbmod.submit_job(self.conn, "j1", _spec(4, [2, 2]))  # 阶段1需 7
        j2 = dbmod.submit_job(self.conn, "j2", _spec(4, [2, 2]))
        c1 = self._claim("w1")
        c2 = self._claim("w2")
        for c in (c1, c2):
            self.sched.mark_loaded(c["job_id"], c["token"], c["need"])
            self.assertTrue(_finish(self.sched, c,
                                    {"next_need": 7, "output_hash": "x"}))
        # held=4/4，free=2，两者都要 7 → 死锁；claim 触发回收并登记清理任务。
        # 受害者的额度在物理清理完成前不释放：重试循环会连锁回收，本轮先返回 None
        # （真实 worker 会由清理线程异步完成清理后下一轮 poll 领取）。
        self.assertIsNone(self._claim("w1"))
        snap = self.sched.quota_snapshot()
        # 两个互等者都会被连锁回收：held 全部转为待清理，总额度仍被占用
        self.assertEqual(snap["used"], 8)
        self.assertEqual(snap["cleaning"], 8)
        pending = self.sched.list_cleanups(dbmod.CLEANUP_PENDING)
        self.assertEqual(len(pending), 2)
        self.assertTrue(all(r["reason"] == dbmod.REASON_DEADLOCK_BUST
                            for r in pending))
        self.assertEqual(sorted(r["amount"] for r in pending), [4, 4])
        held = {a["job_id"]: a["held"] for a in snap["allocations"]}
        self.assertEqual(held[j1], 4)
        self.assertEqual(held[j2], 4)

        # 物理清理完成后额度才归还，任一作业得以扩容到 7 并被领取
        done = _drain_cleanups(self.sched)
        self.assertEqual(len(done), 2)
        snap2 = self.sched.quota_snapshot()
        self.assertEqual(snap2["cleaning"], 0)
        self.assertEqual(snap2["used"], 0)
        nxt = self._claim("w1")
        self.assertIsNotNone(nxt)
        self.assertEqual(nxt["need"], 7)
        self.assertEqual(self.sched.quota_snapshot()["used"], 7)

        self.sched.mark_loaded(nxt["job_id"], nxt["token"], 7)
        self.assertTrue(_finish(self.sched, nxt,
                                {"next_need": 8, "output_hash": "y"}))
        # 扩容者作业成功又登记了 job_done 清理（held=7），抽干后受害者才拿得到 7
        _drain_cleanups(self.sched)
        # 受害者由另一个进程重新装载接续（真实接手势态）；它自己的清理已完成
        last = self._claim("w3")
        self.assertIsNotNone(last)
        self.assertEqual(last["path"], dbmod.PATH_RELOAD)
        self.sched.mark_loaded(last["job_id"], last["token"], last["need"])
        self.assertTrue(_finish(self.sched, last,
                                {"next_need": 9, "output_hash": "z"}))
        # 两个作业都成功，各自又登记了 job_done 清理；抽干后额度归零
        _drain_cleanups(self.sched)
        for j in (j1, j2):
            self.assertEqual(self.sched.get_job(j)["status"],
                             dbmod.JOB_SUCCEEDED)
        self.assertEqual(self.sched.quota_snapshot()["used"], 0)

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
        """随机争抢下，held 总和任何时候都不得超过总额度，且全部作业最终跑完。"""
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
        # 三个已完成作业各自登记 job_done 清理，抽干后额度才释放给第 4 个
        _drain_cleanups(self.sched)
        # 阶段1 全部想要 7：每轮死锁解除都伴随清理任务，清理完成才释放额度。
        # claim 内部可能连锁回收多个作业并登记清理，因此每次领取后抽干清理，
        # 让 4 个作业依次推进；整个过程 held 总和永不超过总额度。
        seen = set()
        for round_ in range(60):
            c = self._claim("rescue-%d" % round_)
            _drain_cleanups(self.sched)  # 归还连锁回收/作业结束产生的待清理占用
            if c is None:
                if len(seen) == 4:
                    break
                continue
            self.assertLessEqual(self.sched.quota_snapshot()["used"], 10)
            self.sched.mark_loaded(c["job_id"], c["token"], c["need"])
            _finish(self.sched, c, {"next_need": 8, "output_hash": "h2"})
            _drain_cleanups(self.sched)  # 作业成功登记的 job_done 清理
            seen.add(c["job_id"])
        self.assertEqual(len(seen), 4)
        # 全部成功后抽干残留清理，额度归零
        _drain_cleanups(self.sched)
        self.assertEqual(self.sched.quota_snapshot()["used"], 0)
        self.assertEqual(self.sched.quota_snapshot()["cleaning"], 0)

    # -- 清理生命周期 --------------------------------------------------------

    def test_quota_returned_only_after_cleanup_completes(self) -> None:
        """作业成功后额度继续计入，直到清理任务 done 才归还，且只归还一次。"""
        j = dbmod.submit_job(self.conn, "j", _spec(2, [0, 0]))
        c = self._claim("w1")
        self.sched.mark_loaded(j, c["token"], 2)
        _finish(self.sched, c, {"next_need": 3, "output_hash": "h0"})
        c2 = self._claim("w1")
        self.sched.mark_loaded(j, c2["token"], 3)
        _finish(self.sched, c2, {"next_need": 4, "output_hash": "h1"})
        # 作业已成功（两个阶段都完成），但工作区清理未完成：额度仍被占用
        self.assertEqual(self.sched.get_job(j)["status"], dbmod.JOB_SUCCEEDED)
        snap = self.sched.quota_snapshot()
        self.assertEqual(snap["used"], 3)
        self.assertEqual(snap["cleaning"], 3)
        task = self.sched.claim_cleanup("cleaner-1")
        self.assertIsNotNone(task)
        self.assertEqual(task["amount"], 3)
        self.assertEqual(task["reason"], dbmod.REASON_JOB_DONE)
        # 清理进行中，额度依旧占用
        self.assertEqual(self.sched.quota_snapshot()["used"], 3)
        self.assertTrue(self.sched.complete_cleanup(
            task["cleanup_id"], task["token"], "cleaner-1"))
        snap2 = self.sched.quota_snapshot()
        self.assertEqual(snap2["used"], 0)
        self.assertEqual(snap2["cleaning"], 0)
        # 重复完成 / 错误 token 都不能再次归还
        self.assertFalse(self.sched.complete_cleanup(
            task["cleanup_id"], task["token"], "cleaner-1"))
        self.assertFalse(self.sched.complete_cleanup(
            task["cleanup_id"], "stale-token", "cleaner-2"))
        # 终态只有一个 done 行
        self.assertEqual(len(self.sched.list_cleanups(dbmod.CLEANUP_DONE)), 1)
        self.assertEqual(self.sched.quota_snapshot()["used"], 0)

    def test_killed_cleaner_lease_taken_over_and_quota_once(self) -> None:
        """清理进程失约后任务重新置回 pending，被另一进程接续，额度只还一次。"""
        j1 = dbmod.submit_job(self.conn, "j1", _spec(4, [0]))
        j2 = dbmod.submit_job(self.conn, "j2", _spec(2, [0]))
        for j in (j1, j2):
            c = self._claim("w-%s" % j)
            self.sched.mark_loaded(j, c["token"], c["need"])
            _finish(self.sched, c, {"next_need": c["need"] + 1,
                                    "output_hash": "h"})
        self.assertEqual(self.sched.quota_snapshot()["used"], 6)
        # 第一个清理者领取两个任务后“猝死”
        first = self.sched.claim_cleanup("victim-cleaner")
        self.assertIsNotNone(first)
        second = self.sched.claim_cleanup("victim-cleaner")
        self.assertIsNotNone(second)
        self.assertIsNone(self.sched.claim_cleanup("victim-cleaner"))
        # 租约未过期：别的进程还不能接续
        self.assertIsNone(self.sched.claim_cleanup("rescue"))
        # 模拟强杀：清理租约过期
        for cid in (first["cleanup_id"], second["cleanup_id"]):
            self.conn.execute(
                "UPDATE cleanups SET expires_at=? WHERE id=?",
                (time.time() - 1, cid))
        self.conn.commit()
        # 救援进程重新领取（fencing 递增），并完成全部清理
        rescued = []
        for _ in range(2):
            t = self.sched.claim_cleanup("rescue")
            self.assertIsNotNone(t)
            self.assertEqual(t["fencing"], 2)
            self.assertTrue(
                self.sched.complete_cleanup(t["cleanup_id"], t["token"], "rescue"))
            rescued.append(t)
        self.assertEqual({t["cleanup_id"] for t in rescued},
                         {first["cleanup_id"], second["cleanup_id"]})
        self.assertIsNone(self.sched.claim_cleanup("rescue"))
        # 每个任务只有一个 done 终态，额度恰好归还一次
        self.assertEqual(len(self.sched.list_cleanups(dbmod.CLEANUP_DONE)), 2)
        self.assertEqual(self.sched.quota_snapshot()["used"], 0)
        self.assertEqual(self.sched.quota_snapshot()["cleaning"], 0)
        # 旧 token 的迟到完成必须被拒
        self.assertFalse(self.sched.complete_cleanup(
            first["cleanup_id"], first["token"], "victim-cleaner"))

    def test_stuck_cleanup_does_not_block_fit_jobs(self) -> None:
        """清理卡住时，只要剩余额度足够，其他阶段照常领取。"""
        # 占 5 的作业成功后清理一直挂着（任务停在 running）
        j_big = dbmod.submit_job(self.conn, "big", _spec(5, [0]))
        c = self._claim("w1")
        self.sched.mark_loaded(j_big, c["token"], 5)
        _finish(self.sched, c, {"next_need": 6, "output_hash": "hb"})
        stuck = self.sched.claim_cleanup("slow-cleaner")
        self.assertIsNotNone(stuck)
        snap = self.sched.quota_snapshot()
        self.assertEqual(snap["used"], 5)           # 待清理占用继续计入
        self.assertEqual(snap["free"], 5)
        # 一个只需 2 的新作业：剩余额度足够，照常领取并完成
        j_small = dbmod.submit_job(self.conn, "small", _spec(2, [0]))
        c2 = self._claim("w2")
        self.assertIsNotNone(c2)
        self.assertEqual(c2["job_id"], j_small)
        self.sched.mark_loaded(j_small, c2["token"], 2)
        _finish(self.sched, c2, {"next_need": 3, "output_hash": "hs"})
        self.assertEqual(self.sched.quota_snapshot()["used"], 7)
        # 放得下 3 的作业仍可领取；需要超过剩余额度的则只能等
        j_mid = dbmod.submit_job(self.conn, "mid", _spec(3, [0]))
        c3 = self._claim("w3")
        self.assertIsNotNone(c3)
        self.assertEqual(c3["job_id"], j_mid)
        j_huge = dbmod.submit_job(self.conn, "huge", _spec(4, [0]))
        self.assertIsNone(self._claim("w4"))         # free 只剩 0，领不动
        # 卡住的清理最终完成后，额度释放，huge 才能开始
        self.assertTrue(self.sched.complete_cleanup(
            stuck["cleanup_id"], stuck["token"], "slow-cleaner"))
        _drain_cleanups(self.sched)                  # small/mid 的 job_done 清理
        c4 = self._claim("w4")
        self.assertIsNotNone(c4)
        self.assertEqual(c4["job_id"], j_huge)

    def test_failed_job_cleanup_returns_quota(self) -> None:
        """失败作业同样登记清理任务，物理清理完成后额度归还。"""
        j = dbmod.submit_job(self.conn, "j", _spec(3, [1, 0]))
        c = self._claim("w1")
        self.sched.mark_loaded(j, c["token"], 3)
        self.assertTrue(self.sched.fail_stage(
            j, c["stage_id"], c["token"], c["fencing"],
            "boom", "w1"))
        self.assertEqual(self.sched.get_job(j)["status"], dbmod.JOB_FAILED)
        snap = self.sched.quota_snapshot()
        self.assertEqual(snap["used"], 3)
        self.assertEqual(snap["cleaning"], 3)
        task = self.sched.claim_cleanup("cleaner")
        self.assertEqual(task["reason"], dbmod.REASON_JOB_FAILED)
        self.assertTrue(self.sched.complete_cleanup(
            task["cleanup_id"], task["token"], "cleaner"))
        self.assertEqual(self.sched.quota_snapshot()["used"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
