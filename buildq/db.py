"""SQLite 持久化层与队列调度器。

设计要点
========

* 单个 SQLite 文件即全部持久状态（WAL 模式 + 繁忙重试），HTTP 服务器是无状态的，
  工作进程也直接读同一个库；因此服务器崩溃重启后，已确认的进度与结果原样保留。
* 每个作业在 ``allocations`` 表里有一行，记录它当前占有的工作区额度（``held``）、
  这些额度是否已经装载成真实工作区（``loaded``），以及占有者的租约。
* 作业夹具是一张 **DAG**：每个阶段的 ``deps`` 列出它的直接前置阶段（缺省为上一阶段，
  即经典顺序作业）。互不依赖的就绪分支可由多个进程并行执行；汇合阶段只有在**全部
  直接前置的已确认产物**到齐后才能领取，并按这些前置产物给出的需求之和申请额度。
* 阶段只有在**该作业拿到足额工作区额度**后才能开始；等待扩容时已经留用的额度
  仍然计入总额度（``SUM(held)`` 始终不超过可配置的总额度 ``workspace_quota``）。
* 多个作业互相等待对方扩容时（等待图出现环），调度器选择一个受害作业，要求它
  **交还**全部工作区（``held`` 归零），由其他作业先扩容；受害作业之后重新申请、
  重新装载并从最近一个已确认阶段继续（reload 路径）。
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

DEFAULT_LEASE_TTL = 15.0  # 秒，工作进程每 TTL/3 心跳一次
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
    seq          INTEGER NOT NULL,           -- 阶段序号，从 0 开始（也是稳定排序键）
    name         TEXT NOT NULL,
    spec_json    TEXT NOT NULL,
    status       TEXT NOT NULL,
    result_json  TEXT,                      -- 已确认的阶段结果
    deps_json    TEXT,                      -- 直接前置阶段的 seq 列表（DAG 边）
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
    held          INTEGER NOT NULL DEFAULT 0,   -- 已占有额度（等待扩容时也计入总额）
    loaded        INTEGER NOT NULL DEFAULT 0,   -- 已实际装载成工作区的额度
    owner_worker  TEXT,                        -- 当前归属的进程
    owner_token   TEXT,
    owner_fencing INTEGER,
    updated_at    REAL NOT NULL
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
"""


def init_db(conn: sqlite3.Connection, workspace_quota: int) -> None:
    """建表并把可配置的工作区总额度写入 meta（已存在则保留旧值）。"""
    conn.executescript(SCHEMA)
    # 老库迁移：stages 表早期版本没有 deps_json 列，补上（顺序夹具回填为“上一阶段”）
    cols = {r["name"] for r in conn.execute("PRAGMA table_info(stages)")}
    if "deps_json" not in cols:
        conn.execute("ALTER TABLE stages ADD COLUMN deps_json TEXT")
        conn.execute(
            "UPDATE stages SET deps_json=CASE WHEN seq=0 THEN '[]'"
            " ELSE json_array(seq-1) END WHERE deps_json IS NULL")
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

def _normalize_deps(stages: list[dict[str, Any]]) -> list[list[int]]:
    """把夹具里的 ``deps`` 规范成每阶段的直接前置 seq 列表。

    * 缺省（顺序夹具）：第 0 阶段无前置，其余阶段直接依赖上一阶段；
    * 显式给出时，元素可以是阶段序号（int）或阶段名（str），统一解析为序号；
    * 提交时即拒绝越界、自依赖与任何形式的循环依赖。
    """
    names = [str(st.get("name", "stage-%d" % i)) for i, st in enumerate(stages)]
    name_to_seq: dict[str, int] = {}
    for i, nm in enumerate(names):
        name_to_seq.setdefault(nm, i)  # 同名取第一个，保持确定性

    deps: list[list[int]] = []
    for seq, st in enumerate(stages):
        raw = st.get("deps")
        if raw is None:
            out = [] if seq == 0 else [seq - 1]
        else:
            if not isinstance(raw, (list, tuple)):
                raise ValueError("阶段 %d 的 deps 必须是数组" % seq)
            out = []
            for ref in raw:
                if isinstance(ref, bool):
                    raise ValueError("阶段 %d 的 deps 含非法引用 %r" % (seq, ref))
                if isinstance(ref, int):
                    target = ref
                elif isinstance(ref, str):
                    if ref not in name_to_seq:
                        raise ValueError("阶段 %d 依赖了未知阶段名 %r" % (seq, ref))
                    target = name_to_seq[ref]
                else:
                    raise ValueError("阶段 %d 的 deps 含非法引用 %r" % (seq, ref))
                if target < 0 or target >= len(stages):
                    raise ValueError("阶段 %d 依赖了越界阶段 %d" % (seq, target))
                if target == seq:
                    raise ValueError("阶段 %d 不能依赖自身（循环依赖）" % seq)
                if target not in out:
                    out.append(target)
        deps.append(sorted(out))

    # 环检测（Kahn）：同时保证依赖只指向已存在的阶段
    indeg = [len(d) for d in deps]
    children: list[list[int]] = [[] for _ in stages]
    for seq, d in enumerate(deps):
        for p in d:
            children[p].append(seq)
    ready = [i for i, n in enumerate(indeg) if n == 0]
    seen = 0
    while ready:
        cur = ready.pop()
        seen += 1
        for ch in children[cur]:
            indeg[ch] -= 1
            if indeg[ch] == 0:
                ready.append(ch)
    if seen != len(stages):
        raise ValueError("作业存在循环依赖，无法提交")
    return deps


def submit_job(conn: sqlite3.Connection, name: str, spec: dict[str, Any],
               priority: int = 0) -> str:
    """提交一个多阶段作业。spec 结构见 buildq.fixtures。"""
    job_id = "job-%s" % uuid.uuid4().hex[:12]
    now = time.time()
    stages = spec["stages"]
    if not stages:
        raise ValueError("作业至少需要一个阶段")
    deps = _normalize_deps(stages)  # 循环/越界引用在入队前就拒绝，不写任何状态
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "INSERT INTO jobs(id, name, spec_json, status, priority, submitted_at)"
            " VALUES(?,?,?,?,?,?)",
            (job_id, name, json.dumps(spec, sort_keys=True), JOB_QUEUED, priority, now),
        )
        for seq, st in enumerate(stages):
            conn.execute(
                "INSERT INTO stages(id, job_id, seq, name, spec_json, status, deps_json)"
                " VALUES(?,?,?,?,?,?,?)",
                (
                    "stg-%s" % uuid.uuid4().hex[:12],
                    job_id,
                    seq,
                    st.get("name", "stage-%d" % seq),
                    json.dumps(st, sort_keys=True),
                    STAGE_QUEUED,
                    json.dumps(deps[seq]),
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

    def __init__(self, conn: sqlite3.Connection, lease_ttl: float = DEFAULT_LEASE_TTL):
        self.conn = conn
        self.lease_ttl = lease_ttl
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
            "SELECT job_id, held, loaded, owner_worker FROM allocations ORDER BY job_id"
        ).fetchall()
        used = sum(r["held"] for r in rows)
        return {
            "total": total,
            "used": used,
            "free": total - used,
            "allocations": [dict(r) for r in rows],
        }

    # -- 领取下一可运行阶段 -------------------------------------------------

    def claim_next_stage(self, worker_id: str) -> Optional[dict[str, Any]]:
        """尝试为 worker 领取一个可以开始的阶段。

        返回 dict（含 stage/job/path/need 等）或 None（当前无可领取工作）。
        本方法同时负责扩容、直接复用判定与死锁解除。
        """
        with self._lock:
            for _attempt in range(8):  # 死锁解除后重试若干轮
                claim = self._claim_once(worker_id)
                if claim == "retry":
                    continue  # 本轮做了死锁解除，状态已变化，重新尝试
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

            # 候选 = 作业里存在“全部直接前置都已成功”的 queued 阶段（DAG 就绪）。
            # 排序：尚未开始的作业优先（让不同作业的小阶段能并行分发到多进程），
            # 其后是运行中的作业——本 worker 已装载的优先（直接复用），再按 FIFO。
            candidates = conn.execute(
                """
                SELECT j.id AS job_id, j.submitted_at, j.status AS job_status,
                       a.held AS held, a.loaded AS loaded,
                       a.owner_worker AS owner_worker
                  FROM jobs j JOIN allocations a ON a.job_id=j.id
                 WHERE j.status IN (?, ?)
                 ORDER BY (j.status=?) DESC,                -- queued(未开始) 优先并行
                          (a.owner_worker=?) DESC,           -- 本 worker 已装载优先复用
                          a.held DESC,
                          j.priority DESC,
                          j.submitted_at
                """,
                (JOB_QUEUED, JOB_RUNNING, JOB_QUEUED, worker_id),
            ).fetchall()

            blocked_candidates = []  # 有就绪阶段、但拿不到足额额度的作业
            for cand in candidates:
                job_id = cand["job_id"]
                stages = self.list_stages(job_id)
                ready = self._ready_stages(stages)
                if not ready:
                    continue
                stage_row = ready[0]
                need = self._stage_need(conn, job_id, stage_row)
                held = cand["held"]

                # 本作业所有并发存活的阶段（不含目标及其祖先）都会保留工作区，
                # 必须一并计入本次申请，避免同一作业的分支互相挤占额度。
                required = self._alive_requirement(stages, stage_row, need)
                free = total_quota - used

                if held >= required:
                    # 额度已足额：判断复用还是（重新）装载，然后发放租约
                    grant = self._grant(conn, worker_id, job_id, stage_row,
                                        need, held, now)
                    conn.commit()
                    return grant

                if free >= required - held:
                    # 全局空闲额度足够扩容：扩容到足额后发放
                    self._grow_allocation(conn, job_id, held, required, worker_id, now)
                    used += required - held
                    grant = self._grant(conn, worker_id, job_id, stage_row,
                                        need, required, now)
                    conn.commit()
                    return grant
                # 额度不足，继续看下一个候选（小阶段作业可能直接放得下 → 并行）
                blocked_candidates.append((cand, required))

            # 所有可推进的作业都拿不到足额额度 —— 检查是否构成扩容互等死锁
            busted = self._maybe_bust_deadlock(
                conn, blocked_candidates, total_quota, now)
            if busted:
                conn.commit()
                return "retry"  # 状态已变化，外层重试
            # 没有死锁：本次没有可领取的工作，交给调用方退避轮询
            conn.commit()
            return None
        except Exception:
            conn.rollback()
            raise

    # -- DAG 结构与阶段需求 -------------------------------------------------

    @staticmethod
    def stage_deps(stage_row: sqlite3.Row) -> list[int]:
        """阶段直接前置的 seq 列表；老数据缺列时回退为“上一阶段”。"""
        raw = stage_row["deps_json"]
        if raw is None:
            return [] if stage_row["seq"] == 0 else [stage_row["seq"] - 1]
        return [int(x) for x in json.loads(raw)]

    def _ready_stages(self, stages: list[sqlite3.Row]) -> list[sqlite3.Row]:
        """返回所有“可立即开始”的 queued 阶段（直接前置全部已确认），按 seq 排序。"""
        by_seq = {st["seq"]: st for st in stages}
        ready = []
        for st in stages:
            if st["status"] != STAGE_QUEUED:
                continue
            deps = self.stage_deps(st)
            if all(d in by_seq and by_seq[d]["status"] == STAGE_SUCCEEDED
                   for d in deps):
                ready.append(st)
        return sorted(ready, key=lambda r: r["seq"])

    def _alive_requirement(self, stages: list[sqlite3.Row],
                           target: sqlite3.Row, need: int) -> int:
        """申请 ``target`` 时机体总共需要多少工作区。

        汇合阶段的需求是各直接前置产物给出的需求之和；此外，其他并发存活、
        又不属于 target 祖先链的阶段（例如并行分支）也各自保留工作区，
        一并计入，保证同一作业内部不会互相挤占额度。
        """
        deps_map = {st["seq"]: self.stage_deps(st) for st in stages}
        target_seq = target["seq"]
        ancestors: set[int] = set()
        stack = list(deps_map.get(target_seq, []))
        while stack:
            x = stack.pop()
            if x in ancestors:
                continue
            ancestors.add(x)
            stack.extend(deps_map.get(x, []))

        # 某已确认阶段若已被某个阶段（运行中或已确认的直接子阶段）接管/折叠，
        # 它的工作区就不再单独保留，避免重复计入。
        folded: set[int] = set()
        for st in stages:
            if st["status"] in (STAGE_RUNNING, STAGE_SUCCEEDED):
                folded.update(deps_map.get(st["seq"], []))

        total = need
        for st in stages:
            seq = st["seq"]
            if seq == target_seq or seq in ancestors:
                continue
            if st["status"] == STAGE_RUNNING:
                # 运行中分支的工作区仍然真实占用：按其实际装载量计
                total += self._stage_need(self.conn, st["job_id"], st)
            elif st["status"] == STAGE_SUCCEEDED and seq not in folded:
                # 已确认但尚未被后续阶段折叠的分支：工作区仍在，按其装载量计
                # （即该阶段结果的 workspace_used，而非它给下一阶段的需求）
                res = json.loads(st["result_json"])
                total += int(res.get("workspace_used", res["next_need"]))
        return total

    def _stage_need(self, conn: sqlite3.Connection, job_id: str,
                    stage_row: sqlite3.Row) -> int:
        """阶段需要的工作区额度。

        根阶段（无前置）由夹具显式给出 ``workspace``；其余阶段的需求“由直接前置
        的已确认产物决定”——汇合阶段按各前置产物给出的需求之和申请。
        """
        deps = self.stage_deps(stage_row)
        if not deps:
            return int(json.loads(stage_row["spec_json"]).get("workspace", 1))
        total = 0
        for d in deps:
            prev = conn.execute(
                "SELECT status, result_json FROM stages WHERE job_id=? AND seq=?",
                (job_id, d),
            ).fetchone()
            if (prev is None or prev["status"] != STAGE_SUCCEEDED
                    or not prev["result_json"]):
                raise RuntimeError("前置阶段 %d 缺少已确认结果，无法确定工作区需求" % d)
            total += int(json.loads(prev["result_json"])["next_need"])
        return total

    def _grow_allocation(self, conn, job_id, old_held, new_held, worker_id, now):
        conn.execute(
            "UPDATE allocations SET held=?, updated_at=? WHERE job_id=?",
            (new_held, now, job_id),
        )
        log_event(conn, "quota_grow", job_id=job_id, worker_id=worker_id,
                  detail={"from": old_held, "to": new_held})

    def _grant(self, conn, worker_id, job_id, stage_row, need, held, now):
        """额度已足额：确定执行路径、写租约、把阶段置为 running。"""
        deps = self.stage_deps(stage_row)
        alloc = conn.execute(
            "SELECT * FROM allocations WHERE job_id=?", (job_id,)
        ).fetchone()
        # 复用只对“本进程刚填好、且正是本阶段唯一直接前置”的那个工作区成立。
        # 只看本作业的任意存活租约是不够的：并行的兄弟分支可能属于别的进程，
        # 而同一进程上的兄弟分支也不含本阶段所需的前置产物。汇合阶段有多个前置，
        # 必须按全部前置产物重新装载，绝不复用单个分支的工作区。
        active = None
        if len(deps) == 1:
            active = conn.execute(
                "SELECT * FROM leases WHERE job_id=? AND worker_id=?"
                " AND expires_at>? AND stage_id IN"
                " (SELECT id FROM stages WHERE job_id=? AND seq IN (%s))"
                % ",".join("?" * len(deps)),
                (job_id, worker_id, now, job_id, *deps),
            ).fetchone()
        is_same_worker = active is not None and alloc["loaded"] > 0

        if not deps:
            # 根阶段：全新装载
            path = PATH_FRESH
            new_loaded = 0  # 等 worker 实际装载后再 mark_loaded
        elif len(deps) == 1 and is_same_worker:
            # 同一进程沿用已填好的工作区直接进入下一阶段
            path = PATH_REUSE
            new_loaded = alloc["loaded"]
        else:
            # 工作区曾被交还（死锁解除）、原进程租约失效，或这是汇合阶段
            # （必须读入全部前置产物）：重新装载后接续
            path = PATH_RELOAD
            new_loaded = 0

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
                  detail={"seq": stage_row["seq"], "need": need, "held": held})
        return {
            "job_id": job_id,
            "stage_id": stage_row["id"],
            "seq": stage_row["seq"],
            "stage_name": stage_row["name"],
            "spec": json.loads(stage_row["spec_json"]),
            "deps": deps,
            "token": token,
            "fencing": fencing,
            "path": path,
            "need": need,
            "expires_at": expires,
        }

    def _maybe_bust_deadlock(self, conn, blocked, total_quota, now) -> bool:
        """扩容互等时让一个受害作业交还工作区。

        入参 ``blocked`` 是本次领取尝试中**拥有就绪阶段、却拿不到足额额度**的作业
        ``(candidate, required)`` 列表。若队列里还有任何可推进的作业（有就绪阶段
        且本次没试到，或试过但能放下），它就不会出现在这里——调用方只在整轮都
        拿不到额度时才来询问，因此这里只需确认受害者存在。

        选择当前持有额度最少、最早提交的作业作为受害者（确定性、不会让大作业
        永远饿死：已 held=0 的作业不选）。
        """
        if not blocked:
            return False
        # 受害者必须是“占着额度不放”的等待者（held>0），且**没有任何正在运行的分支**：
        # 运行中的分支仍在真实使用工作区，不能被收回（否则其工作区脱离额度核算）；
        # 它一定会推进（完成或被 reaper 接管），所以排除它不会造成活锁。
        victims = []
        for cand, req in blocked:
            if cand["held"] <= 0:
                continue
            running = conn.execute(
                "SELECT COUNT(*) AS c FROM stages WHERE job_id=? AND status=?",
                (cand["job_id"], STAGE_RUNNING)).fetchone()["c"]
            if running == 0:
                victims.append((cand, req))
        if not victims:
            return False
        # 确定性：持有最少 → 最早提交。被交还后 held=0 立即退出受害者集合，
        # 环被打破，其余作业得以扩容，因此不会活锁。
        victim = sorted(victims, key=lambda v: (v[0]["held"], v[0]["submitted_at"]))[0][0]
        conn.execute(
            "UPDATE allocations SET held=0, loaded=0, owner_worker=NULL, owner_token=NULL,"
            " owner_fencing=NULL, updated_at=? WHERE job_id=?",
            (now, victim["job_id"]),
        )
        log_event(conn, "quota_reclaimed", job_id=victim["job_id"],
                  detail={"reason": "deadlock_bust", "released": victim["held"]})
        return True

    # -- 装载完成登记（worker 建好工作区后调用） ----------------------------

    def mark_loaded(self, job_id: str, token: str, loaded_amount: int) -> bool:
        """工作区已实际装载：把 loaded 记为 held。必须持有当前有效租约。

        DAG 作业可能同时在多个进程上跑不同分支，因此这里按**租约 token** 校验，
        而不是按每作业唯一的 ``owner_token``——否则后领取的分支会把先领取分支的
        归属覆盖掉，导致其装载登记被误拒。
        """
        with self._lock:
            conn = self.conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                lease = conn.execute(
                    "SELECT * FROM leases WHERE job_id=? AND token=? AND expires_at>?",
                    (job_id, token, time.time()),
                ).fetchone()
                if lease is None:
                    conn.rollback()
                    return False
                conn.execute(
                    "UPDATE allocations SET loaded=?, owner_worker=?, owner_token=?,"
                    " owner_fencing=?, updated_at=? WHERE job_id=?",
                    (loaded_amount, lease["worker_id"], token,
                     lease["fencing"], time.time(), job_id),
                )
                log_event(conn, "workspace_loaded", job_id=job_id,
                          stage_id=lease["stage_id"], worker_id=lease["worker_id"],
                          detail={"loaded": loaded_amount})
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
                    # 全部阶段完成：按阶段序号汇总已确认结果为最终结果（DAG 下
                    # 阶段完成顺序无关，排序后结果稳定）
                    rows = conn.execute(
                        "SELECT seq, name, result_json, deps_json FROM stages"
                        " WHERE job_id=? ORDER BY seq",
                        (job_id,)).fetchall()
                    final = {
                        "job_id": job_id,
                        "status": JOB_SUCCEEDED,
                        "stages": [
                            {"seq": r["seq"], "name": r["name"],
                             "deps": json.loads(r["deps_json"] or "[]"),
                             "result": json.loads(r["result_json"])}
                            for r in rows
                        ],
                    }
                    conn.execute(
                        "UPDATE jobs SET status=?, finished_at=?, final_result_json=?"
                        " WHERE id=?",
                        (JOB_SUCCEEDED, now, json.dumps(final, sort_keys=True), job_id),
                    )
                    # 工作区全部归还总额度，租约随之结束
                    conn.execute("DELETE FROM leases WHERE job_id=?", (job_id,))
                    conn.execute(
                        "UPDATE allocations SET held=0, loaded=0, owner_worker=NULL,"
                        " owner_token=NULL, owner_fencing=NULL, updated_at=? WHERE job_id=?",
                        (now, job_id),
                    )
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
                # 未完成的阶段标记为失败（汇合作业的其他分支不再等待）
                conn.execute(
                    "UPDATE stages SET status=?, finished_at=? WHERE job_id=?"
                    " AND status=?", (STAGE_FAILED, now, job_id, STAGE_QUEUED),
                )
                conn.execute("DELETE FROM leases WHERE job_id=?", (job_id,))
                conn.execute(
                    "UPDATE jobs SET status=?, finished_at=?, final_result_json=? WHERE id=?",
                    (JOB_FAILED, now,
                     json.dumps({"status": JOB_FAILED, "error": error}, sort_keys=True),
                     job_id),
                )
                conn.execute(
                    "UPDATE allocations SET held=0, loaded=0, owner_worker=NULL,"
                    " owner_token=NULL, owner_fencing=NULL, updated_at=? WHERE job_id=?",
                    (now, job_id),
                )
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
                    # 只删这条过期租约：DAG 作业可能还有别的分支持有未过期的
                    # 健康租约，不能被一个失约分支连坐清掉。
                    conn.execute("DELETE FROM leases WHERE stage_id=?",
                                 (lease["stage_id"],))
                    # 同一作业若仍有其他未过期的健康租约，其工作区无需作废；
                    # 否则清空归属（**保留 held**：等待扩容时留用的额度仍计入总额，
                    # 接手进程重新装载 reload 后继续使用同一额度）。
                    alive = conn.execute(
                        "SELECT COUNT(*) AS c FROM leases WHERE job_id=? AND expires_at>?",
                        (lease["job_id"], now),
                    ).fetchone()["c"]
                    if alive == 0:
                        conn.execute(
                            "UPDATE allocations SET loaded=0, owner_worker=NULL,"
                            " owner_token=NULL, owner_fencing=NULL, updated_at=?"
                            " WHERE job_id=?",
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
