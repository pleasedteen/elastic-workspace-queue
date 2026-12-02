"""SQLite 持久化层与队列调度器。

设计要点
========

* 单个 SQLite 文件即全部持久状态（WAL 模式 + 繁忙重试），HTTP 服务器是无状态的，
  工作进程也直接读同一个库；因此服务器崩溃重启后，已确认的进度与结果原样保留。
* 每个作业在 ``allocations`` 表里有一行，记录它当前占有的工作区额度（``held``）、
  这些额度是否已经装载成真实工作区（``loaded``），以及占有者的租约。
* 阶段只有在**该作业拿到足额工作区额度**后才能开始；等待扩容时已经留用的额度
  仍然计入总额度（``SUM(held)`` 始终不超过可配置的总额度 ``workspace_quota``）。
* 多个作业互相等待对方扩容时（等待图出现环），调度器选择一个受害作业，要求它
  **交还**全部工作区：``held`` 不立即清零，而是转入 ``cleaning`` 并在 ``cleanups``
  表登记一条持久化清理任务，由其他作业先扩容；物理工作区实际删除完成后额度才归还，
  受害作业之后重新申请、重新装载并从最近一个已确认阶段继续（reload 路径）。
* **清理与额度归还解耦**：扩容互等交还、作业成功/失败都只登记清理任务
  （pending → running → done）。清理期间占用继续计入总额度（``/quota`` 的
  ``cleaning`` 字段）；清理任务带独立租约，清理进程被强杀后，用同一数据库重启
  队列的其他进程可以接续，``running→done`` 的一次性状态迁移保证额度只归还一次。
* 所有进度更新与配额归属变更都必须携带当前有效租约（token + fencing 序号）。
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
import uuid
from typing import Any, Optional

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------

JOB_QUEUED = "queued"
JOB_RUNNING = "running"
JOB_SUCCEEDED = "succeeded"
JOB_FAILED = "failed"

STAGE_QUEUED = "queued"
STAGE_RUNNING = "running"
STAGE_SUCCEEDED = "succeeded"
STAGE_FAILED = "failed"

# 三条执行路径（事件里的 path 字段，运行记录据此区分）：
PATH_FRESH = "fresh"   # 全新装载（第 0 阶段，或被收回后重新装载）
PATH_REUSE = "reuse"   # 同一进程沿用已填好的工作区直接进入下一阶段
PATH_RELOAD = "reload"  # 交还工作区后重新装载，接续已确认阶段结果

# 工作区清理任务状态：
CLEANUP_PENDING = "pending"  # 已登记，等待任一工作进程领取
CLEANUP_RUNNING = "running"  # 已被某进程领取，物理清理进行中（带租约）
CLEANUP_DONE = "done"        # 物理清理完成，额度已归还（终态，只允许到达一次）

# 清理任务的来源：
REASON_DEADLOCK_BUST = "deadlock_bust"  # 扩容互等触发的工作区交还
REASON_JOB_DONE = "job_done"            # 作业成功结束
REASON_JOB_FAILED = "job_failed"        # 作业失败结束

DEFAULT_LEASE_TTL = 15.0  # 秒，工作进程每 TTL/3 心跳一次
DEFAULT_CLEANUP_TTL = 30.0  # 秒，清理任务租约；失约后可被其他进程接续
BUSY_TIMEOUT = 10.0


# ---------------------------------------------------------------------------
# 连接与建表
# ---------------------------------------------------------------------------

def connect(db_path: str) -> sqlite3.Connection:
    """打开一个到队列库的连接（调用方各自持有一个连接）。"""
    os.makedirs(os.path.dirname(os.path.abspath(db_path)) or ".", exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=BUSY_TIMEOUT, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=%d" % int(BUSY_TIMEOUT * 1000))
    return conn


SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS jobs (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    spec_json       TEXT NOT NULL,           -- 多阶段夹具定义
    status          TEXT NOT NULL,
    priority        INTEGER NOT NULL DEFAULT 0,
    submitted_at    REAL NOT NULL,
    finished_at     REAL,
    final_result_json TEXT
);

CREATE TABLE IF NOT EXISTS stages (
    id           TEXT PRIMARY KEY,
    job_id       TEXT NOT NULL REFERENCES jobs(id),
    seq          INTEGER NOT NULL,           -- 阶段序号，从 0 开始
    name         TEXT NOT NULL,
    spec_json    TEXT NOT NULL,
    status       TEXT NOT NULL,
    result_json  TEXT,                      -- 已确认的阶段结果
    started_at   REAL,
    finished_at  REAL,
    UNIQUE(job_id, seq)
);

CREATE TABLE IF NOT EXISTS leases (
    stage_id    TEXT PRIMARY KEY REFERENCES stages(id),
    job_id      TEXT NOT NULL REFERENCES jobs(id),
    worker_id   TEXT NOT NULL,
    token       TEXT NOT NULL,              -- 租约令牌
    fencing     INTEGER NOT NULL,           --  fencing 序号，每次接管 +1
    expires_at  REAL NOT NULL,
    path        TEXT NOT NULL               -- 本次运行走的是 fresh/reuse/reload
);

CREATE TABLE IF NOT EXISTS allocations (
    -- 每个作业一行：它当前持有的工作区额度与归属租约
    job_id        TEXT PRIMARY KEY REFERENCES jobs(id),
    held          INTEGER NOT NULL DEFAULT 0,   -- 已占有额度（等待扩容/待清理时都计入总额）
    loaded        INTEGER NOT NULL DEFAULT 0,   -- 已实际装载成工作区的额度
    cleaning      INTEGER NOT NULL DEFAULT 0,   -- held 中等待物理清理、不可再用的部分
    owner_worker  TEXT,                        -- 当前归属的进程
    owner_token   TEXT,
    owner_fencing INTEGER,
    updated_at    REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS cleanups (
    -- 持久化的工作区清理任务：物理工作区实际删除完成后才归还 held 额度。
    -- 任务可被任一工作进程领取；领取进程失约（强杀等）后租约过期、重新置回
    -- pending，由其他进程接续。running→done 只能发生一次，因此额度只归还一次。
    id           TEXT PRIMARY KEY,
    job_id       TEXT NOT NULL REFERENCES jobs(id),
    reason       TEXT NOT NULL,             -- deadlock_bust / job_done / job_failed
    amount       INTEGER NOT NULL,          -- 完成后应归还的额度
    status       TEXT NOT NULL,             -- pending / running / done
    worker_id    TEXT,
    token        TEXT,
    fencing      INTEGER NOT NULL DEFAULT 0, -- 每次接续 +1
    claimed_at   REAL,
    expires_at   REAL,
    finished_at  REAL,
    attempts     INTEGER NOT NULL DEFAULT 0,
    created_at   REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    ts         REAL NOT NULL,
    job_id     TEXT,
    stage_id   TEXT,
    worker_id  TEXT,
    kind       TEXT NOT NULL,
    path       TEXT,
    detail_json TEXT
);

CREATE INDEX IF NOT EXISTS idx_stages_job ON stages(job_id, seq);
CREATE INDEX IF NOT EXISTS idx_events_job ON events(job_id, id);
CREATE INDEX IF NOT EXISTS idx_cleanups_status ON cleanups(status, expires_at);
"""


def _ensure_column(conn: sqlite3.Connection, table: str, column: str, ddl: str) -> None:
    """轻量迁移：老库缺少的列按 DDL 补上（SQLite 不支持 ADD COLUMN IF NOT EXISTS）。"""
    cols = {r["name"] for r in conn.execute("PRAGMA table_info(%s)" % table).fetchall()}
    if column not in cols:
        conn.execute("ALTER TABLE %s ADD COLUMN %s %s" % (table, column, ddl))


def init_db(conn: sqlite3.Connection, workspace_quota: int) -> None:
    """建表并把可配置的工作区总额度写入 meta（已存在则保留旧值）。"""
    conn.executescript(SCHEMA)
    _ensure_column(conn, "allocations", "cleaning", "INTEGER NOT NULL DEFAULT 0")
    row = conn.execute("SELECT value FROM meta WHERE key='workspace_quota'").fetchone()
    if row is None:
        conn.execute(
            "INSERT INTO meta(key, value) VALUES('workspace_quota', ?)",
            (str(int(workspace_quota)),),
        )
    conn.commit()


def get_quota(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT value FROM meta WHERE key='workspace_quota'").fetchone()
    return int(row["value"])


# ---------------------------------------------------------------------------
# 事件
# ---------------------------------------------------------------------------

def log_event(
    conn: sqlite3.Connection,
    kind: str,
    *,
    job_id: Optional[str] = None,
    stage_id: Optional[str] = None,
    worker_id: Optional[str] = None,
    path: Optional[str] = None,
    detail: Optional[dict[str, Any]] = None,
) -> None:
    conn.execute(
        "INSERT INTO events(ts, job_id, stage_id, worker_id, kind, path, detail_json)"
        " VALUES(?,?,?,?,?,?,?)",
        (
            time.time(),
            job_id,
            stage_id,
            worker_id,
            kind,
            path,
            json.dumps(detail, sort_keys=True) if detail is not None else None,
        ),
    )


# ---------------------------------------------------------------------------
# 提交
# ---------------------------------------------------------------------------

def submit_job(conn: sqlite3.Connection, name: str, spec: dict[str, Any],
               priority: int = 0) -> str:
    """提交一个多阶段作业。spec 结构见 buildq.fixtures。"""
    job_id = "job-%s" % uuid.uuid4().hex[:12]
    now = time.time()
    stages = spec["stages"]
    if not stages:
        raise ValueError("作业至少需要一个阶段")
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "INSERT INTO jobs(id, name, spec_json, status, priority, submitted_at)"
            " VALUES(?,?,?,?,?,?)",
            (job_id, name, json.dumps(spec, sort_keys=True), JOB_QUEUED, priority, now),
        )
        for seq, st in enumerate(stages):
            conn.execute(
                "INSERT INTO stages(id, job_id, seq, name, spec_json, status)"
                " VALUES(?,?,?,?,?,?)",
                (
                    "stg-%s" % uuid.uuid4().hex[:12],
                    job_id,
                    seq,
                    st.get("name", "stage-%d" % seq),
                    json.dumps(st, sort_keys=True),
                    STAGE_QUEUED,
                ),
            )
        conn.execute(
            "INSERT INTO allocations(job_id, held, loaded, updated_at) VALUES(?,0,0,?)",
            (job_id, now),
        )
        log_event(conn, "job_submitted", job_id=job_id,
                  detail={"name": name, "stages": len(stages)})
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return job_id


# ---------------------------------------------------------------------------
# 调度器
# ---------------------------------------------------------------------------

class Scheduler:
    """所有状态变更都经过这个类；每个方法自行开短事务（BEGIN IMMEDIATE）。"""

    def __init__(self, conn: sqlite3.Connection, lease_ttl: float = DEFAULT_LEASE_TTL,
                 cleanup_ttl: float = DEFAULT_CLEANUP_TTL):
        self.conn = conn
        self.lease_ttl = lease_ttl
        self.cleanup_ttl = cleanup_ttl
        # 进程内串行化，配合 SQLite 写锁，保证调度决策原子
        self._lock = threading.RLock()

    # -- 只读 ---------------------------------------------------------------

    def get_job(self, job_id: str) -> Optional[sqlite3.Row]:
        return self.conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()

    def get_job_spec(self, job_id: str) -> dict[str, Any]:
        row = self.get_job(job_id)
        if row is None:
            raise KeyError(job_id)
        return json.loads(row["spec_json"])

    def list_stages(self, job_id: str) -> list[sqlite3.Row]:
        return list(self.conn.execute(
            "SELECT * FROM stages WHERE job_id=? ORDER BY seq", (job_id,)))

    def list_events(self, job_id: Optional[str] = None, limit: int = 500) -> list[sqlite3.Row]:
        if job_id:
            return list(self.conn.execute(
                "SELECT * FROM events WHERE job_id=? ORDER BY id DESC LIMIT ?",
                (job_id, limit)))
        return list(self.conn.execute(
            "SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,)))

    def list_jobs(self) -> list[sqlite3.Row]:
        return list(self.conn.execute("SELECT * FROM jobs ORDER BY submitted_at"))

    def quota_snapshot(self) -> dict[str, Any]:
        total = get_quota(self.conn)
        rows = self.conn.execute(
            "SELECT job_id, held, loaded, cleaning, owner_worker"
            " FROM allocations ORDER BY job_id"
        ).fetchall()
        used = sum(r["held"] for r in rows)
        cleaning = sum(r["cleaning"] for r in rows)
        return {
            "total": total,
            "used": used,                       # 含待物理清理的占用
            "cleaning": cleaning,               # 其中等待清理、不可再用的部分
            "free": total - used,
            "allocations": [dict(r) for r in rows],
        }

    def list_cleanups(self, status: Optional[str] = None) -> list[sqlite3.Row]:
        """查看清理任务（/quota 与自验证用）。"""
        if status:
            return list(self.conn.execute(
                "SELECT * FROM cleanups WHERE status=? ORDER BY id", (status,)))
        return list(self.conn.execute("SELECT * FROM cleanups ORDER BY id"))

    # -- 领取下一可运行阶段 -------------------------------------------------

    def claim_next_stage(self, worker_id: str) -> Optional[dict[str, Any]]:
        """尝试为 worker 领取一个可以开始的阶段。

        返回 dict（含 stage/job/path/need 等）或 None（当前无可领取工作）。
        本方法同时负责扩容、直接复用判定与死锁解除。
        """
        with self._lock:
            for _attempt in range(8):  # 死锁解除/异步清理后重试若干轮
                claim = self._claim_once(worker_id)
                if claim == "retry":
                    # 本轮做了死锁解除，或额度要等异步清理完成：短暂等待后重试，
                    # 让清理线程有机会把待清理的工作区删掉并归还额度
                    self._lock.release()
                    try:
                        time.sleep(0.05)
                    finally:
                        self._lock.acquire()
                    continue  # 本轮状态已变化，重新尝试
                return claim  # dict=领取成功；None=当前没有可领取的工作
            return None

    def _claim_once(self, worker_id: str) -> Any:
        """返回值：dict=领取成功；None=没活干；"retry"=做了死锁解除，请重试。"""
        conn = self.conn
        conn.execute("BEGIN IMMEDIATE")
        try:
            now = time.time()
            total_quota = get_quota(conn)
            used = conn.execute("SELECT COALESCE(SUM(held),0) AS x FROM allocations").fetchone()["x"]

            # 候选 = 存在“前置阶段全部成功”的 queued 阶段的作业。
            # 排序：尚未开始的作业优先（让不同作业的小阶段能并行分发到多进程），
            # 其后是运行中的作业——本 worker 已装载的优先（直接复用），再按 FIFO。
            candidates = conn.execute(
                """
                SELECT j.id AS job_id, j.submitted_at, j.status AS job_status,
                       a.held AS held, a.loaded AS loaded,
                       a.owner_worker AS owner_worker,
                       (SELECT MIN(s.seq) FROM stages s
                          WHERE s.job_id=j.id AND s.status=?) AS next_seq
                  FROM jobs j JOIN allocations a ON a.job_id=j.id
                 WHERE j.status IN (?, ?)
                   AND a.cleaning = 0          -- 工作区待清理的作业暂不可再领取，
                                                -- 等物理清理完成、额度归还后重新装载
                   AND EXISTS (
                       SELECT 1 FROM stages s
                        WHERE s.job_id=j.id AND s.status=?
                          AND s.seq = (
                              SELECT COUNT(*) FROM stages p
                               WHERE p.job_id=j.id AND p.status=?))
                 ORDER BY (j.status=?) DESC,                -- queued(未开始) 优先并行
                          (a.owner_worker=?) DESC,           -- 本 worker 已装载优先复用
                          a.held DESC,
                          j.priority DESC,
                          j.submitted_at
                """,
                (STAGE_QUEUED, JOB_QUEUED, JOB_RUNNING, STAGE_QUEUED,
                 STAGE_SUCCEEDED, JOB_QUEUED, worker_id),
            ).fetchall()

            for cand in candidates:
                job_id = cand["job_id"]
                stage_row = conn.execute(
                    "SELECT * FROM stages WHERE job_id=? AND status=? ORDER BY seq LIMIT 1",
                    (job_id, STAGE_QUEUED),
                ).fetchone()
                # 防御：跳过前置阶段尚未全部确认的阶段（只领取链头）
                done_before = conn.execute(
                    "SELECT COUNT(*) AS c FROM stages WHERE job_id=? AND seq<? AND status=?",
                    (job_id, stage_row["seq"], STAGE_SUCCEEDED)).fetchone()["c"]
                if done_before != stage_row["seq"]:
                    continue
                need = self._stage_need(conn, job_id, stage_row)
                held = cand["held"]
                free = total_quota - used

                if held >= need:
                    # 额度已足额：判断复用还是（重新）装载，然后发放租约
                    grant = self._grant(conn, worker_id, job_id, stage_row,
                                        need, held, now)
                    conn.commit()
                    return grant

                if free >= need - held:
                    # 全局空闲额度足够扩容：扩容到足额后发放
                    new_held = need
                    used += new_held - held
                    self._grow_allocation(conn, job_id, held, new_held, worker_id, now)
                    grant = self._grant(conn, worker_id, job_id, stage_row,
                                        need, new_held, now)
                    conn.commit()
                    return grant
                # 额度不足，继续看下一个候选（小阶段作业可能直接放得下 → 并行）

            # 所有候选都拿不到足额额度 —— 检查是否构成扩容互等死锁
            busted = self._maybe_bust_deadlock(conn, candidates, total_quota, now)
            conn.commit()
            if busted:
                return "retry"  # 状态已变化，外层重试
            return None
        except Exception:
            conn.rollback()
            raise

    def _stage_need(self, conn: sqlite3.Connection, job_id: str,
                    stage_row: sqlite3.Row) -> int:
        """阶段需要的工作区额度。

        第 0 阶段由夹具显式给出；后续阶段的需求“由上一阶段的产物决定”——
        读取上一阶段已确认结果里的 ``next_need``。
        """
        seq = stage_row["seq"]
        if seq == 0:
            return int(json.loads(stage_row["spec_json"]).get("workspace", 1))
        prev = conn.execute(
            "SELECT result_json FROM stages WHERE job_id=? AND seq=?",
            (job_id, seq - 1),
        ).fetchone()
        if prev is None or not prev["result_json"]:
            raise RuntimeError("上一阶段缺少已确认结果，无法确定工作区需求")
        return int(json.loads(prev["result_json"])["next_need"])

    def _grow_allocation(self, conn, job_id, old_held, new_held, worker_id, now):
        conn.execute(
            "UPDATE allocations SET held=?, updated_at=? WHERE job_id=?",
            (new_held, now, job_id),
        )
        log_event(conn, "quota_grow", job_id=job_id, worker_id=worker_id,
                  detail={"from": old_held, "to": new_held})

    def _grant(self, conn, worker_id, job_id, stage_row, need, held, now):
        """额度已足额：确定执行路径、写租约、把阶段置为 running。"""
        seq = stage_row["seq"]
        alloc = conn.execute(
            "SELECT * FROM allocations WHERE job_id=?", (job_id,)
        ).fetchone()
        # 只有仍然持有“当前有效租约”的归属才算数；租约在阶段间迁移、
        # 作业收尾/被回收/接管时删除，旧的 owner_token 痕迹不能用于复用判定。
        active = conn.execute(
            "SELECT * FROM leases WHERE job_id=? AND worker_id=? AND expires_at>?",
            (job_id, worker_id, now),
        ).fetchone()
        is_same_worker = active is not None and alloc["owner_worker"] == worker_id

        if seq == 0:
            # 第 0 阶段：全新装载
            path = PATH_FRESH
            new_loaded = 0  # 等 worker 实际装载后再 mark_loaded
        elif alloc["loaded"] == 0 or not is_same_worker:
            # 工作区曾被交还（死锁解除）或原进程租约失效：重新装载后接续
            path = PATH_RELOAD
            new_loaded = 0
        else:
            # 同一进程沿用已填好的工作区直接进入下一阶段
            path = PATH_REUSE
            new_loaded = alloc["loaded"]

        token = uuid.uuid4().hex
        if active is not None:
            # 租约随阶段迁移：同一进程、同一归属链，fencing 保持不变
            fencing = active["fencing"]
            conn.execute("DELETE FROM leases WHERE stage_id=?", (active["stage_id"],))
        else:
            fencing = int(conn.execute(
                "SELECT COALESCE(MAX(fencing),0)+1 AS x FROM leases WHERE job_id=?",
                (job_id,)).fetchone()["x"])
        expires = now + self.lease_ttl

        conn.execute(
            "INSERT INTO leases(stage_id, job_id, worker_id, token, fencing, expires_at, path)"
            " VALUES(?,?,?,?,?,?,?)",
            (stage_row["id"], job_id, worker_id, token, fencing, expires, path),
        )
        conn.execute(
            "UPDATE stages SET status=?, started_at=COALESCE(started_at,?) WHERE id=?",
            (STAGE_RUNNING, now, stage_row["id"]),
        )
        conn.execute(
            "UPDATE jobs SET status=? WHERE id=? AND status=?",
            (JOB_RUNNING, job_id, JOB_QUEUED),
        )
        conn.execute(
            "UPDATE allocations SET held=?, loaded=?, owner_worker=?, owner_token=?,"
            " owner_fencing=?, updated_at=? WHERE job_id=?",
            (held, new_loaded, worker_id, token, fencing, now, job_id),
        )
        log_event(conn, "stage_claimed", job_id=job_id, stage_id=stage_row["id"],
                  worker_id=worker_id, path=path,
                  detail={"seq": seq, "need": need, "held": held})
        return {
            "job_id": job_id,
            "stage_id": stage_row["id"],
            "seq": seq,
            "stage_name": stage_row["name"],
            "spec": json.loads(stage_row["spec_json"]),
            "token": token,
            "fencing": fencing,
            "path": path,
            "need": need,
            "expires_at": expires,
        }

    def _maybe_bust_deadlock(self, conn, candidates, total_quota, now) -> bool:
        """扩容互等时让一个受害作业交还工作区。

        判定：所有未完成作业都在等额度，且没有任何作业能靠现有空闲额度满足，
        并且每个等待者都有健康租约（说明它们真的会一直占着等）——即形成等待环。
        选择当前持有额度最少、且不在本进程临界区的作业作为受害者（确定性、
        不会让大作业永远饿死：已 held=0 的作业不选）。
        """
        if not candidates:
            return False
        free = total_quota - conn.execute(
            "SELECT COALESCE(SUM(held),0) AS x FROM allocations"
        ).fetchone()["x"]
        # 是否每个候选都无法被当前空闲额度满足
        blocked = []
        for cand in candidates:
            stage_row = conn.execute(
                "SELECT * FROM stages WHERE job_id=? AND status=? ORDER BY seq LIMIT 1",
                (cand["job_id"], STAGE_QUEUED),
            ).fetchone()
            need = self._stage_need(conn, cand["job_id"], stage_row)
            if cand["held"] < need and free < need - cand["held"]:
                blocked.append((cand, need))
        if len(blocked) != len(candidates):
            return False  # 还有作业能推进，不算死锁
        # 所有作业互等。受害者必须是“占着额度不放”的等待者（held>0）。
        # 阶段间隙的作业持有的是存续租约（绑定刚完成的阶段），同样算健康占有者；
        # held=0 的作业没占任何东西，不可能是环的贡献者，跳过。
        victims = [cand for cand, _need in blocked if cand["held"] > 0]
        if not victims:
            return False
        # 确定性：持有最少 → 最早提交。被交还后 held 全部转为待清理、立即退出
        # 受害者集合，环被打破，其余作业得以扩容，因此不会活锁。
        victim = sorted(victims, key=lambda c: (c["held"], c["submitted_at"]))[0]
        amount = int(victim["held"])
        now = time.time()
        # 工作区不再立即释放：held 原样保留（继续计入 /quota），全部转入待清理
        # 状态并登记持久化清理任务，等物理删除完成后才归还额度。
        conn.execute(
            "UPDATE allocations SET cleaning=?, loaded=0, owner_worker=NULL,"
            " owner_token=NULL, owner_fencing=NULL, updated_at=? WHERE job_id=?",
            (amount, now, victim["job_id"]),
        )
        # 受害者的存续租约随之失效，后续只能从已确认产物 reload 接续
        conn.execute("DELETE FROM leases WHERE job_id=?", (victim["job_id"],))
        self._enqueue_cleanup(conn, victim["job_id"], REASON_DEADLOCK_BUST, amount, now)
        log_event(conn, "quota_reclaimed", job_id=victim["job_id"],
                  detail={"reason": "deadlock_bust", "released": amount,
                          "cleanup": "pending"})
        return True

    # -- 工作区清理任务（物理清理完成才归还额度） ---------------------------

    def _enqueue_cleanup(self, conn: sqlite3.Connection, job_id: str,
                         reason: str, amount: int, now: Optional[float] = None) -> str:
        """登记一个待执行的工作区清理任务（调用方已持有写事务）。"""
        now = now if now is not None else time.time()
        cleanup_id = "cln-%s" % uuid.uuid4().hex
        conn.execute(
            "INSERT INTO cleanups(id, job_id, reason, amount, status, attempts,"
            " created_at) VALUES(?,?,?,?,?,?,?)",
            (cleanup_id, job_id, reason, int(amount), CLEANUP_PENDING, 0, now),
        )
        log_event(conn, "cleanup_enqueued", job_id=job_id,
                  detail={"reason": reason, "amount": int(amount),
                          "cleanup_id": cleanup_id})
        return cleanup_id

    def claim_cleanup(self, worker_id: str) -> Optional[dict[str, Any]]:
        """领取一个工作区清理任务（任意工作进程都可领取/接续）。

        先把过期未完成的 running 任务重新置回 pending（原领取进程可能已被强杀），
        再领取最早的 pending 任务并发放带 fencing 的清理租约。
        返回任务 dict；没有待清理任务时返回 None。
        """
        with self._lock:
            conn = self.conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                now = time.time()
                # 失约接续：清理租约过期的 running 任务重新排队
                stale = conn.execute(
                    "SELECT * FROM cleanups WHERE status=? AND expires_at<=?",
                    (CLEANUP_RUNNING, now)).fetchall()
                for row in stale:
                    conn.execute(
                        "UPDATE cleanups SET status=?, worker_id=NULL, token=NULL,"
                        " expires_at=NULL WHERE id=?",
                        (CLEANUP_PENDING, row["id"]))
                    log_event(conn, "cleanup_stale", job_id=row["job_id"],
                              worker_id=row["worker_id"],
                              detail={"cleanup_id": row["id"],
                                      "old_fencing": row["fencing"],
                                      "attempts": row["attempts"]})
                task = conn.execute(
                    "SELECT * FROM cleanups WHERE status=? ORDER BY created_at, id"
                    " LIMIT 1", (CLEANUP_PENDING,)).fetchone()
                if task is None:
                    conn.commit()
                    return None
                token = uuid.uuid4().hex
                fencing = int(task["fencing"]) + 1
                expires = now + self.cleanup_ttl
                conn.execute(
                    "UPDATE cleanups SET status=?, worker_id=?, token=?, fencing=?,"
                    " claimed_at=?, expires_at=?, attempts=attempts+1 WHERE id=?",
                    (CLEANUP_RUNNING, worker_id, token, fencing, now, expires,
                     task["id"]))
                log_event(conn, "cleanup_claimed", job_id=task["job_id"],
                          worker_id=worker_id,
                          detail={"cleanup_id": task["id"], "reason": task["reason"],
                                  "fencing": fencing, "attempts": task["attempts"] + 1})
                conn.commit()
                return {
                    "cleanup_id": task["id"],
                    "job_id": task["job_id"],
                    "reason": task["reason"],
                    "amount": int(task["amount"]),
                    "token": token,
                    "fencing": fencing,
                    "expires_at": expires,
                }
            except Exception:
                conn.rollback()
                raise

    def heartbeat_cleanup(self, cleanup_id: str, token: str) -> bool:
        """清理任务续租（物理清理可能很慢，例如阻塞在外部依赖上）。"""
        with self._lock:
            conn = self.conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute(
                    "SELECT * FROM cleanups WHERE id=?", (cleanup_id,)).fetchone()
                if (row is None or row["token"] != token
                        or row["status"] != CLEANUP_RUNNING):
                    conn.rollback()
                    return False
                conn.execute(
                    "UPDATE cleanups SET expires_at=? WHERE id=?",
                    (time.time() + self.cleanup_ttl, cleanup_id))
                conn.commit()
                return True
            except Exception:
                conn.rollback()
                raise

    def complete_cleanup(self, cleanup_id: str, token: str,
                         worker_id: str) -> bool:
        """物理工作区已删除：把任务置为 done 并归还额度。

        ``running→done`` 是带 token 校验的一次性状态迁移，done 任务对任何后续
        调用（重复完成、旧持有者迟到的完成）都返回 False，因此额度**只归还一次**。
        """
        with self._lock:
            conn = self.conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                task = conn.execute(
                    "SELECT * FROM cleanups WHERE id=?", (cleanup_id,)).fetchone()
                if (task is None or task["status"] != CLEANUP_RUNNING
                        or task["token"] != token):
                    conn.rollback()
                    return False
                now = time.time()
                # 终态只允许到达一次；状态条件保证并发/重复调用不会二次归还
                cur = conn.execute(
                    "UPDATE cleanups SET status=?, finished_at=? WHERE id=?"
                    " AND status=?",
                    (CLEANUP_DONE, now, cleanup_id, CLEANUP_RUNNING))
                if cur.rowcount != 1:  # 防御：已被其他进程置终态
                    conn.rollback()
                    return False
                alloc = conn.execute(
                    "SELECT * FROM allocations WHERE job_id=?",
                    (task["job_id"],)).fetchone()
                if alloc is not None:
                    # 清理期间该作业不会被调度（cleaning>0），held 不会变化，
                    # 直接按 held 全额归还；cleaning 同步清零，作业回到可申请状态。
                    held = int(alloc["held"])
                    conn.execute(
                        "UPDATE allocations SET held=0, loaded=0, cleaning=0,"
                        " updated_at=? WHERE job_id=?",
                        (now, task["job_id"]))
                else:
                    held = 0
                log_event(conn, "cleanup_done", job_id=task["job_id"],
                          worker_id=worker_id,
                          detail={"cleanup_id": cleanup_id, "reason": task["reason"],
                                  "returned": held, "fencing": task["fencing"]})
                conn.commit()
                return True
            except Exception:
                conn.rollback()
                raise

    # -- 装载完成登记（worker 建好工作区后调用） ----------------------------

    def mark_loaded(self, job_id: str, token: str, loaded_amount: int) -> bool:
        """工作区已实际装载：把 loaded 记为 held。必须持有当前有效租约。"""
        with self._lock:
            conn = self.conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute(
                    "SELECT a.* FROM allocations a WHERE a.job_id=?", (job_id,)
                ).fetchone()
                if not row or row["owner_token"] != token:
                    conn.rollback()
                    return False
                conn.execute(
                    "UPDATE allocations SET loaded=?, updated_at=? WHERE job_id=?",
                    (loaded_amount, time.time(), job_id),
                )
                log_event(conn, "workspace_loaded", job_id=job_id,
                          worker_id=row["owner_worker"], detail={"loaded": loaded_amount})
                conn.commit()
                return True
            except Exception:
                conn.rollback()
                raise

    # -- 心跳 ---------------------------------------------------------------

    def heartbeat(self, job_id: str, stage_id: str, token: str,
                  fencing: int) -> bool:
        """续租。只有持有当前有效租约（token + fencing 均匹配）才能续。"""
        with self._lock:
            conn = self.conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute(
                    "SELECT l.*, s.status AS stage_status FROM leases l"
                    " JOIN stages s ON s.id=l.stage_id WHERE l.stage_id=?",
                    (stage_id,)).fetchone()
                if (row is None or row["token"] != token
                        or row["fencing"] != fencing
                        or row["stage_status"] != STAGE_RUNNING
                        or row["expires_at"] <= time.time()):
                    # 阶段已确认（租约只是在阶段间存续）、租约已过期或已易主：
                    # 一律拒绝续租，过期租约只能等 reaper 回收后被接手
                    conn.rollback()
                    return False
                conn.execute(
                    "UPDATE leases SET expires_at=? WHERE stage_id=?",
                    (time.time() + self.lease_ttl, stage_id),
                )
                conn.execute(
                    "UPDATE allocations SET updated_at=? WHERE job_id=?",
                    (time.time(), job_id),
                )
                conn.commit()
                return True
            except Exception:
                conn.rollback()
                raise

    # -- 阶段完成/失败（仅租约持有者） --------------------------------------

    def complete_stage(self, job_id: str, stage_id: str, token: str, fencing: int,
                       result: dict[str, Any], worker_id: str) -> bool:
        """确认一个阶段的结果并释放该阶段租约。

        成功后若这是最后阶段则收尾作业；否则保留工作区额度，等待下一阶段复用
        或被调度器收回。返回 False 表示租约已失效，调用方必须放弃本次写入。
        """
        with self._lock:
            conn = self.conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                lease = conn.execute(
                    "SELECT * FROM leases WHERE stage_id=?", (stage_id,)
                ).fetchone()
                if (lease is None or lease["token"] != token
                        or lease["fencing"] != fencing
                        or lease["worker_id"] != worker_id):
                    conn.rollback()
                    return False
                stage = conn.execute("SELECT * FROM stages WHERE id=?",
                                     (stage_id,)).fetchone()
                if stage["status"] != STAGE_RUNNING:
                    conn.rollback()
                    return False
                now = time.time()
                conn.execute(
                    "UPDATE stages SET status=?, result_json=?, finished_at=? WHERE id=?",
                    (STAGE_SUCCEEDED, json.dumps(result, sort_keys=True), now, stage_id),
                )
                # 租约不删除：它代表该进程对作业工作区的持续归属（下一阶段复用），
                # 仅标记为 completed；真正删除发生在作业收尾或被回收/接管时。
                conn.execute(
                    "UPDATE leases SET expires_at=? WHERE stage_id=?",
                    (now + self.lease_ttl, stage_id),
                )
                log_event(conn, "stage_succeeded", job_id=job_id, stage_id=stage_id,
                          worker_id=worker_id, path=lease["path"],
                          detail={"seq": stage["seq"], "next_need": result.get("next_need")})

                remaining = conn.execute(
                    "SELECT COUNT(*) AS c FROM stages WHERE job_id=? AND status=?",
                    (job_id, STAGE_QUEUED)).fetchone()["c"]
                if remaining == 0:
                    # 最后阶段：汇总所有已确认阶段结果为最终结果
                    rows = conn.execute(
                        "SELECT seq, name, result_json FROM stages WHERE job_id=? ORDER BY seq",
                        (job_id,)).fetchall()
                    final = {
                        "job_id": job_id,
                        "status": JOB_SUCCEEDED,
                        "stages": [
                            {"seq": r["seq"], "name": r["name"],
                             "result": json.loads(r["result_json"])}
                            for r in rows
                        ],
                    }
                    conn.execute(
                        "UPDATE jobs SET status=?, finished_at=?, final_result_json=?"
                        " WHERE id=?",
                        (JOB_SUCCEEDED, now, json.dumps(final, sort_keys=True), job_id),
                    )
                    # 租约随之结束；工作区额度**不立即归还**——登记持久化清理任务，
                    # 待物理工作区实际删除完成后由 complete_cleanup 一次性归还，
                    # 清理期间该占用继续计入 /quota。
                    conn.execute("DELETE FROM leases WHERE job_id=?", (job_id,))
                    alloc = conn.execute(
                        "SELECT * FROM allocations WHERE job_id=?", (job_id,)
                    ).fetchone()
                    amount = int(alloc["held"]) if alloc else 0
                    conn.execute(
                        "UPDATE allocations SET cleaning=?, loaded=0, owner_worker=NULL,"
                        " owner_token=NULL, owner_fencing=NULL, updated_at=? WHERE job_id=?",
                        (amount, now, job_id),
                    )
                    self._enqueue_cleanup(conn, job_id, REASON_JOB_DONE, amount, now)
                    log_event(conn, "job_succeeded", job_id=job_id,
                              worker_id=worker_id, detail={"stages": len(rows)})
                conn.commit()
                return True
            except Exception:
                conn.rollback()
                raise

    def fail_stage(self, job_id: str, stage_id: str, token: str, fencing: int,
                   error: str, worker_id: str) -> bool:
        with self._lock:
            conn = self.conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                lease = conn.execute(
                    "SELECT * FROM leases WHERE stage_id=?", (stage_id,)
                ).fetchone()
                if (lease is None or lease["token"] != token
                        or lease["fencing"] != fencing
                        or lease["worker_id"] != worker_id):
                    conn.rollback()
                    return False
                now = time.time()
                conn.execute(
                    "UPDATE stages SET status=?, finished_at=? WHERE id=?",
                    (STAGE_FAILED, now, stage_id),
                )
                conn.execute("DELETE FROM leases WHERE job_id=?", (job_id,))
                conn.execute(
                    "UPDATE jobs SET status=?, finished_at=?, final_result_json=? WHERE id=?",
                    (JOB_FAILED, now,
                     json.dumps({"status": JOB_FAILED, "error": error}, sort_keys=True),
                     job_id),
                )
                # 同成功路径：失败作业的工作区也走持久化清理，删完才归还额度
                alloc = conn.execute(
                    "SELECT * FROM allocations WHERE job_id=?", (job_id,)).fetchone()
                amount = int(alloc["held"]) if alloc else 0
                conn.execute(
                    "UPDATE allocations SET cleaning=?, loaded=0, owner_worker=NULL,"
                    " owner_token=NULL, owner_fencing=NULL, updated_at=? WHERE job_id=?",
                    (amount, now, job_id),
                )
                self._enqueue_cleanup(conn, job_id, REASON_JOB_FAILED, amount, now)
                log_event(conn, "job_failed", job_id=job_id, stage_id=stage_id,
                          worker_id=worker_id, detail={"error": error})
                conn.commit()
                return True
            except Exception:
                conn.rollback()
                raise

    # -- 故障接管 -----------------------------------------------------------

    def reap_expired_leases(self) -> int:
        """把过期租约对应的 running 阶段重新置回 queued，等待其他进程接手。

        已确认的阶段结果保留不动，接手方从最近确认点继续（reload 路径）。
        返回被回收的租约数。
        """
        with self._lock:
            conn = self.conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                now = time.time()
                # 回收已过期的租约，包含两种形态：
                # 1) 绑定阶段仍在 running —— 进程在阶段执行中失约，阶段重新排队；
                # 2) 绑定阶段已 succeeded、租约却已过期 —— 进程在阶段间隙死亡，
                #    存续租约失效，接手者不能复用，只能重新装载（reload）。
                # 未过期的存续租约属于正常的阶段切换间隙，绝不能动。
                expired = conn.execute(
                    "SELECT * FROM leases WHERE expires_at<=?", (now,)
                ).fetchall()
                n = 0
                for lease in expired:
                    # 若租约绑定的阶段仍在运行，重新排队等待接手
                    conn.execute(
                        "UPDATE stages SET status=? WHERE id=? AND status=?",
                        (STAGE_QUEUED, lease["stage_id"], STAGE_RUNNING),
                    )
                    conn.execute("DELETE FROM leases WHERE job_id=?",
                                 (lease["job_id"],))
                    # 配额归属清空但**保留 held**：等待扩容时留用的额度仍计入总额，
                    # 接手进程重新装载（reload）后继续使用同一额度。
                    conn.execute(
                        "UPDATE allocations SET loaded=0, owner_worker=NULL,"
                        " owner_token=NULL, owner_fencing=NULL, updated_at=? WHERE job_id=?",
                        (now, lease["job_id"]),
                    )
                    log_event(conn, "lease_expired", job_id=lease["job_id"],
                              stage_id=lease["stage_id"],
                              detail={"old_worker": lease["worker_id"],
                                      "fencing": lease["fencing"]})
                    n += 1
                conn.commit()
                return n
            except Exception:
                conn.rollback()
                raise
