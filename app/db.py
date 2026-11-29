"""SQLite 连接、建表与事务辅助。"""

from __future__ import annotations

import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator


SCHEMA = """
CREATE TABLE IF NOT EXISTS garden (
    id          INTEGER PRIMARY KEY CHECK (id = 1),
    width       INTEGER NOT NULL CHECK (width BETWEEN 1 AND 200),
    height      INTEGER NOT NULL CHECK (height BETWEEN 1 AND 200),
    version     INTEGER NOT NULL DEFAULT 1,
    created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS groups (
    id      TEXT PRIMARY KEY CHECK (id IN ('A', 'B')),
    name    TEXT NOT NULL,
    gate_x  INTEGER NOT NULL,
    gate_y  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS cells (
    x       INTEGER NOT NULL,
    y       INTEGER NOT NULL,
    owner   TEXT REFERENCES groups(id),
    PRIMARY KEY (x, y)
);

CREATE TABLE IF NOT EXISTS plants (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    x           INTEGER NOT NULL,
    y           INTEGER NOT NULL,
    species     TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    UNIQUE (x, y),
    FOREIGN KEY (x, y) REFERENCES cells(x, y)
);

CREATE TABLE IF NOT EXISTS orders (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    status         TEXT NOT NULL CHECK (status IN ('accepted', 'rejected')),
    cells_from_a   TEXT NOT NULL,
    cells_from_b   TEXT NOT NULL,
    transferred    TEXT NOT NULL DEFAULT '[]',
    reasons        TEXT NOT NULL DEFAULT '[]',
    note           TEXT,
    state_version  INTEGER NOT NULL,
    created_at     TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_cells_owner ON cells(owner);
CREATE INDEX IF NOT EXISTS idx_orders_created ON orders(id DESC);
CREATE INDEX IF NOT EXISTS idx_plants_position ON plants(x, y);
"""


def database_path() -> str:
    """数据库文件路径；Docker 中由 DATABASE_PATH 指向持久卷。"""
    return os.environ.get("DATABASE_PATH", str(Path.cwd() / "garden.db"))


def connect() -> sqlite3.Connection:
    path = Path(database_path()).expanduser()
    path.parent.mkdir(parents=True, exist_ok=True)
    # isolation_level=None 让事务边界完全显式，便于 BEGIN IMMEDIATE。
    conn = sqlite3.connect(str(path), timeout=30.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


@contextmanager
def snapshot() -> Iterator[sqlite3.Connection]:
    """只读快照：用延迟事务让多条 SELECT 看到同一个已提交状态。

    读事务不取写锁（WAL 模式下也不阻塞其他写事务），因此可以在事务外做
    耗时的走通检查，同时让并发的植株登记、其他换地单先行落库。
    """
    conn = connect()
    try:
        conn.execute("BEGIN")
        yield conn
        conn.execute("COMMIT")
    except BaseException:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


@contextmanager
def transaction() -> Iterator[sqlite3.Connection]:
    """写事务：立即取得写锁，保证“比对 + 落库”看到同一份最新地界。

    写事务应保持短小：只做状态比对、归属更新和订单插入，耗时的走通检查
    在事务之外完成。并发写操作按 SQLite 写锁排队，不会读到半成品。
    """
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        yield conn
        conn.execute("COMMIT")
    except BaseException:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def init_db() -> None:
    conn = connect()
    try:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.executescript(SCHEMA)
    finally:
        conn.close()
