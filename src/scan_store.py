"""Scan registry and per-scan DB management.

Architecture:
  .local/scans.db       — registry (scan metadata + deletions audit log)
  .local/scan_001.db    — self-contained results for scan 1
  .local/scan_002.db    — self-contained results for scan 2
"""
from __future__ import annotations

import sqlite3
from pathlib import Path
from sqlite3 import Connection


DEFAULT_DB_DIR = Path(__file__).parent.parent / ".local"


def init_registry(db_dir: Path = DEFAULT_DB_DIR) -> Connection:
    """Open or create the scans registry DB."""
    db_dir.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_dir / "scans.db"))
    conn.execute("""
        CREATE TABLE IF NOT EXISTS scans (
            id INTEGER PRIMARY KEY,
            started_at TEXT NOT NULL DEFAULT (datetime('now')),
            finished_at TEXT,
            bucket_name TEXT,
            status TEXT DEFAULT 'running',
            pid INTEGER
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS deletions (
            id INTEGER PRIMARY KEY,
            scan_id INTEGER,
            bucket TEXT NOT NULL,
            key TEXT NOT NULL,
            deleted_at TEXT NOT NULL DEFAULT (datetime('now')),
            FOREIGN KEY(scan_id) REFERENCES scans(id)
        )
    """)
    conn.commit()
    return conn


def start_scan(registry: Connection, bucket_name: str | None = None) -> int:
    """Start a new scan. Raises if one is already running."""
    cur = registry.cursor()
    cur.execute("SELECT id FROM scans WHERE status = 'running' LIMIT 1")
    row = cur.fetchone()
    if row:
        raise RuntimeError(f"Scan #{row[0]} is already running. Resume or cancel it first.")
    cur.execute("INSERT INTO scans (bucket_name) VALUES (?)", (bucket_name,))
    registry.commit()
    return cur.lastrowid


def finish_scan(registry: Connection, scan_id: int, status: str = "done") -> None:
    registry.execute(
        "UPDATE scans SET finished_at = datetime('now'), status = ? WHERE id = ?",
        (status, scan_id),
    )
    registry.commit()


def get_running_scan(registry: Connection) -> int | None:
    cur = registry.execute("SELECT id FROM scans WHERE status = 'running' ORDER BY id DESC LIMIT 1")
    row = cur.fetchone()
    return row[0] if row else None


def scan_db_path(scan_id: int, db_dir: Path = DEFAULT_DB_DIR) -> Path:
    return db_dir / f"scan_{scan_id:03d}.db"


def init_scan_db(scan_id: int, db_dir: Path = DEFAULT_DB_DIR) -> Connection:
    """Create a self-contained DB for a single scan's results."""
    path = scan_db_path(scan_id, db_dir)
    conn = sqlite3.connect(str(path))
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS buckets (
            id INTEGER PRIMARY KEY,
            name TEXT UNIQUE
        );
        CREATE TABLE IF NOT EXISTS groups (
            id INTEGER PRIMARY KEY,
            bucket_id INTEGER NOT NULL,
            group_index INTEGER NOT NULL,
            FOREIGN KEY(bucket_id) REFERENCES buckets(id)
        );
        CREATE TABLE IF NOT EXISTS objects (
            id INTEGER PRIMARY KEY,
            group_id INTEGER NOT NULL,
            key TEXT NOT NULL,
            size INTEGER,
            FOREIGN KEY(group_id) REFERENCES groups(id)
        );
        CREATE TABLE IF NOT EXISTS progress (
            bucket TEXT PRIMARY KEY
        );
    """)
    conn.commit()
    return conn


def insert_bucket(conn: Connection, name: str) -> int:
    conn.execute("INSERT OR IGNORE INTO buckets (name) VALUES (?)", (name,))
    conn.commit()
    cur = conn.execute("SELECT id FROM buckets WHERE name = ?", (name,))
    return cur.fetchone()[0]


def insert_group(conn: Connection, bucket_id: int, idx: int) -> int:
    cur = conn.execute(
        "INSERT INTO groups (bucket_id, group_index) VALUES (?, ?)",
        (bucket_id, idx),
    )
    conn.commit()
    return cur.lastrowid


def insert_objects(conn: Connection, group_id: int, keys: list[str], sizes: list[int | None] | None = None) -> None:
    if sizes:
        conn.executemany(
            "INSERT INTO objects (group_id, key, size) VALUES (?, ?, ?)",
            [(group_id, k, s) for k, s in zip(keys, sizes)],
        )
    else:
        conn.executemany(
            "INSERT INTO objects (group_id, key) VALUES (?, ?)",
            [(group_id, k) for k in keys],
        )
    conn.commit()


def mark_bucket_done(conn: Connection, bucket: str) -> None:
    """Record that a bucket has been fully scanned (for resume)."""
    conn.execute("INSERT OR IGNORE INTO progress (bucket) VALUES (?)", (bucket,))
    conn.commit()


def get_completed_buckets(conn: Connection) -> set[str]:
    """Get buckets already processed in this scan DB."""
    cur = conn.execute("SELECT bucket FROM progress")
    return {row[0] for row in cur.fetchall()}
