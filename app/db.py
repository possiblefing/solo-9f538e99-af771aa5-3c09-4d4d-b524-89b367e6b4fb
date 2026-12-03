"""SQLite 持久层。

设计要点：
- 全部状态集中在 web 服务的单个 SQLite 文件中，两个 worker 无状态，只通过
  HTTP 与 web 交互。worker 被 SIGKILL 后不会留下任何锁或损坏的内存状态。
- 累计归档数 archived_total 只在任务发布（DONE）那一刻 +1，用
  ``WHERE status != 'DONE'`` 条件保证同一任务只计一次；进程重启后数值随
  数据库保留。
- ``snapshot()`` 先做僵尸回收（reap），再在同一事务/同一时点读取
  archived_total 与在途数，保证 Prometheus 与页面看到的两个数字同源。
"""
from __future__ import annotations

import os
import sqlite3
import threading
import time
import uuid

from . import config

_lock = threading.RLock()
_conn: sqlite3.Connection | None = None


def get_conn() -> sqlite3.Connection:
    global _conn
    if _conn is None:
        os.makedirs(os.path.dirname(config.DB_PATH), exist_ok=True)
        conn = sqlite3.connect(config.DB_PATH, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA foreign_keys=ON")
        _init_schema(conn)
        _conn = conn
    return _conn


def _init_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS tasks (
            id            TEXT PRIMARY KEY,
            source_file   TEXT NOT NULL,
            artifact      TEXT,
            status        TEXT NOT NULL,
            worker_id     TEXT,
            archived      INTEGER NOT NULL DEFAULT 0,  -- 1 表示已计入累计归档数
            created_at    REAL NOT NULL,
            updated_at    REAL NOT NULL
        );

        CREATE TABLE IF NOT EXISTS workers (
            worker_id      TEXT PRIMARY KEY,
            last_heartbeat REAL NOT NULL,
            started_at     REAL NOT NULL
        );

        CREATE TABLE IF NOT EXISTS counters (
            name  TEXT PRIMARY KEY,
            value INTEGER NOT NULL
        );
        INSERT OR IGNORE INTO counters(name, value) VALUES ('archived_total', 0);

        -- 一个 worker 同时只能有一个 COMPRESSING 任务（部分唯一索引）
        CREATE UNIQUE INDEX IF NOT EXISTS idx_one_inflight_per_worker
            ON tasks(worker_id) WHERE status = 'COMPRESSING';
        CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);
        """
    )
    conn.commit()


def reset_for_tests(db_path: str) -> None:
    """测试辅助：切换到全新数据库文件。"""
    global _conn
    if _conn is not None:
        _conn.close()
    _conn = None
    config.DB_PATH = db_path
    os.makedirs(os.path.dirname(db_path), exist_ok=True)


# ---------------------------------------------------------------- 心跳与回收

def register_worker(worker_id: str) -> None:
    now = time.time()
    with _lock, get_conn() as conn:
        conn.execute(
            """
            INSERT INTO workers(worker_id, last_heartbeat, started_at)
            VALUES (?, ?, ?)
            ON CONFLICT(worker_id) DO UPDATE
              SET last_heartbeat = excluded.last_heartbeat,
                  started_at = excluded.started_at
            """,
            (worker_id, now, now),
        )
        conn.commit()


def heartbeat(worker_id: str) -> None:
    now = time.time()
    with _lock, get_conn() as conn:
        cur = conn.execute(
            "UPDATE workers SET last_heartbeat = ? WHERE worker_id = ?",
            (now, worker_id),
        )
        if cur.rowcount == 0:
            # 与 register 并发或数据库被重置过：幂等插入，冲突即忽略
            conn.execute(
                "INSERT OR IGNORE INTO workers(worker_id, last_heartbeat, started_at)"
                " VALUES (?, ?, ?)",
                (worker_id, now, now),
            )
        conn.commit()


def _reap_dead_workers(conn: sqlite3.Connection, now: float) -> list[str]:
    """把超时无心跳 worker 的在途任务标记为 INTERRUPTED，返回被回收的任务 id。

    下次任何抓取（页面/API/metrics）都会触发本函数，因此强停后在途数
    立即从下一次抓取中剔除；另一个 worker 的任务不受影响。
    """
    deadline = now - config.HEARTBEAT_TIMEOUT
    dead = [
        r["worker_id"]
        for r in conn.execute(
            "SELECT worker_id FROM workers WHERE last_heartbeat < ?", (deadline,)
        )
    ]
    reaped: list[str] = []
    for wid in dead:
        # 先取出本次将被回收的在途任务 id，避免把历史 INTERRUPTED 重复计入
        ids = [
            r["id"]
            for r in conn.execute(
                "SELECT id FROM tasks WHERE worker_id = ? AND status = 'COMPRESSING'",
                (wid,),
            )
        ]
        if ids:
            conn.executemany(
                "UPDATE tasks SET status = 'INTERRUPTED', updated_at = ?"
                " WHERE id = ? AND status = 'COMPRESSING'",
                [(now, tid) for tid in ids],
            )
            reaped.extend(ids)
    return reaped


def reaped_task_paths() -> list[str]:
    """执行僵尸回收，返回本次新转为 INTERRUPTED 的任务 id。

    web 层按约定拼接 tmp 路径（tmp/<task_id>.gz.tmp）清理半成品文件。
    """
    with _lock, get_conn() as conn:
        now = time.time()
        ids = _reap_dead_workers(conn, now)
        conn.commit()
        return ids


# ---------------------------------------------------------------- 任务生命周期

def create_task(source_file: str, requested_worker: str | None) -> dict:
    now = time.time()
    task_id = uuid.uuid4().hex[:12]
    with _lock, get_conn() as conn:
        conn.execute(
            """
            INSERT INTO tasks(id, source_file, status, worker_id, created_at, updated_at)
            VALUES (?, ?, 'PENDING', ?, ?, ?)
            """,
            (task_id, source_file, requested_worker, now, now),
        )
        conn.commit()
    return get_task(task_id)


def claim_task(worker_id: str) -> dict | None:
    """worker 拉取一个它可执行的任务（PENDING 且未指定其他 worker）。"""
    now = time.time()
    with _lock, get_conn() as conn:
        row = conn.execute(
            """
            SELECT id FROM tasks
             WHERE status = 'PENDING'
               AND (worker_id IS NULL OR worker_id = ?)
             ORDER BY created_at
             LIMIT 1
            """,
            (worker_id,),
        ).fetchone()
        if row is None:
            return None
        # 部分唯一索引保证该 worker 没有第二个在途任务；冲突时放弃本轮
        try:
            conn.execute(
                """
                UPDATE tasks
                   SET status = 'COMPRESSING', worker_id = ?, updated_at = ?
                 WHERE id = ? AND status = 'PENDING'
                """,
                (worker_id, now, row["id"]),
            )
            conn.commit()
        except sqlite3.IntegrityError:
            conn.rollback()
            return None
        return get_task(row["id"])


def publish_task(task_id: str, worker_id: str, artifact: str) -> bool:
    """worker 完成 gzip 并原子落盘后调用：发布成品并累计归档数 +1。

    同事务内用条件 UPDATE 保证：只有首次发布的任务计数 +1，重复上报
    （worker 重试等）不会重复计数。
    """
    now = time.time()
    with _lock, get_conn() as conn:
        row = conn.execute(
            "SELECT status, archived FROM tasks WHERE id = ?", (task_id,)
        ).fetchone()
        if row is None:
            return False
        if row["status"] == "DONE":
            return True  # 幂等：已发布过，不再计数
        cur = conn.execute(
            """
            UPDATE tasks
               SET status = 'DONE', artifact = ?, updated_at = ?, archived = 1
             WHERE id = ? AND worker_id = ? AND status = 'COMPRESSING'
            """,
            (artifact, now, task_id, worker_id),
        )
        if cur.rowcount == 0:
            conn.rollback()
            return False
        if row["archived"] == 0:
            conn.execute(
                "UPDATE counters SET value = value + 1 WHERE name = 'archived_total'"
            )
        conn.commit()
        return True


def get_task(task_id: str) -> dict | None:
    with _lock, get_conn() as conn:
        row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        return dict(row) if row else None


def list_tasks(limit: int = 200) -> list[dict]:
    with _lock, get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM tasks ORDER BY created_at DESC LIMIT ?", (limit,)
        ).fetchall()
        return [dict(r) for r in rows]


# ---------------------------------------------------------------- 同一时点快照

def snapshot() -> dict:
    """返回同一时点的全部对外指标。

    顺序固定为：先回收僵尸（在同一连接/锁内），再读计数与在途数，
    因此 archived_total 与 inflight 永远来自同一时点，页面与
    /metrics 共用本函数。
    """
    now = time.time()
    with _lock, get_conn() as conn:
        reaped = _reap_dead_workers(conn, now)
        archived_total = conn.execute(
            "SELECT value FROM counters WHERE name = 'archived_total'"
        ).fetchone()["value"]
        inflight = conn.execute(
            "SELECT COUNT(*) AS c FROM tasks WHERE status = 'COMPRESSING'"
        ).fetchone()["c"]
        pending = conn.execute(
            "SELECT COUNT(*) AS c FROM tasks WHERE status = 'PENDING'"
        ).fetchone()["c"]
        interrupted = conn.execute(
            "SELECT COUNT(*) AS c FROM tasks WHERE status = 'INTERRUPTED'"
        ).fetchone()["c"]
        done = conn.execute(
            "SELECT COUNT(*) AS c FROM tasks WHERE status = 'DONE'"
        ).fetchone()["c"]

        workers = []
        for r in conn.execute("SELECT * FROM workers ORDER BY worker_id"):
            wid = r["worker_id"]
            t = conn.execute(
                "SELECT id, source_file FROM tasks"
                " WHERE worker_id = ? AND status = 'COMPRESSING'",
                (wid,),
            ).fetchone()
            alive = (now - r["last_heartbeat"]) < config.HEARTBEAT_TIMEOUT
            workers.append(
                {
                    "worker_id": wid,
                    "alive": alive,
                    "last_heartbeat": r["last_heartbeat"],
                    "heartbeat_age": round(now - r["last_heartbeat"], 1),
                    "inflight_task": dict(t) if t else None,
                }
            )
        conn.commit()
        return {
            "timestamp": now,
            "archived_total": archived_total,
            "inflight": inflight,
            "pending": pending,
            "interrupted": interrupted,
            "done": done,
            "workers": workers,
            "reaped_task_ids": reaped,
        }
