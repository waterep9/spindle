"""SQLite 元数据库。

与日志文件的分工：日志段是"大块顺序写"，元数据是"小记录随机读写 + 需要事务"。
把消费组位点提交放进 SQLite 事务，能让"一批分区位点要么全提交要么全不提交"成为
天然属性，而不需要在应用层实现两阶段协议。

连接按线程复用（``threading.local``）。SQLite 连接不能跨线程共享，而 FastAPI 的
同步路由跑在线程池里，逐个请求建连接会带来可观的固定开销。
"""

from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

SCHEMA = """
CREATE TABLE IF NOT EXISTS topics (
    name                 TEXT PRIMARY KEY,
    partitions           INTEGER NOT NULL,
    retention_ms         INTEGER NOT NULL,
    retention_bytes      INTEGER NOT NULL,
    max_record_bytes     INTEGER NOT NULL,
    cleanup_policy       TEXT NOT NULL,
    quota_bytes_per_sec  INTEGER NOT NULL DEFAULT 0,
    state                TEXT NOT NULL DEFAULT 'active',
    created_at           INTEGER NOT NULL,
    updated_at           INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS producer_state (
    producer_id   TEXT NOT NULL,
    topic         TEXT NOT NULL,
    partition     INTEGER NOT NULL,
    epoch         INTEGER NOT NULL,
    last_sequence INTEGER NOT NULL,
    last_offset   INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL,
    PRIMARY KEY (producer_id, topic, partition)
);

CREATE TABLE IF NOT EXISTS consumer_groups (
    id          TEXT PRIMARY KEY,
    topic       TEXT NOT NULL,
    generation  INTEGER NOT NULL,
    created_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS group_members (
    group_id          TEXT NOT NULL,
    member_id         TEXT NOT NULL,
    client_id         TEXT NOT NULL,
    joined_at         INTEGER NOT NULL,
    last_heartbeat_at INTEGER NOT NULL,
    ordinal           INTEGER NOT NULL,
    PRIMARY KEY (group_id, member_id)
);

CREATE TABLE IF NOT EXISTS committed_offsets (
    group_id    TEXT NOT NULL,
    topic       TEXT NOT NULL,
    partition   INTEGER NOT NULL,
    offset      INTEGER NOT NULL,
    member_id   TEXT NOT NULL,
    generation  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL,
    PRIMARY KEY (group_id, topic, partition)
);

CREATE TABLE IF NOT EXISTS audit_log (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    ts      INTEGER NOT NULL,
    actor   TEXT NOT NULL,
    action  TEXT NOT NULL,
    target  TEXT NOT NULL,
    detail  TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_ts ON audit_log(ts DESC);
CREATE INDEX IF NOT EXISTS idx_members_group ON group_members(group_id);
"""


class Database:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._local = threading.local()
        self.write_lock = threading.RLock()
        self._init_schema()

    # ---------------------------------------------------------------- 连接

    def connection(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(str(self.path), timeout=10.0, isolation_level=None, check_same_thread=False)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=10000")
            conn.execute("PRAGMA foreign_keys=ON")
            self._local.conn = conn
        return conn

    def _init_schema(self) -> None:
        conn = self.connection()
        conn.executescript(SCHEMA)
        columns = {row["name"] for row in conn.execute("PRAGMA table_info(topics)")}
        if "state" not in columns:  # 兼容旧版数据文件
            conn.execute("ALTER TABLE topics ADD COLUMN state TEXT NOT NULL DEFAULT 'active'")

    @contextmanager
    def write(self) -> Iterator[sqlite3.Connection]:
        """显式写事务。串行化写入，避免 SQLite 在并发下频繁 SQLITE_BUSY。"""
        with self.write_lock:
            conn = self.connection()
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            else:
                conn.execute("COMMIT")

    def close(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None
