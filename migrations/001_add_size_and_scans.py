"""Migration: add size column to objects, add scans table for snapshots."""
import sqlite3
import sys
from pathlib import Path

DB_PATH = Path(__file__).parent.parent / ".local" / "duplicates.db"


def migrate(db_path: str | Path = DB_PATH):
    conn = sqlite3.connect(str(db_path))
    cur = conn.cursor()

    # 1. Add scans table
    cur.execute("""
        CREATE TABLE IF NOT EXISTS scans (
            id INTEGER PRIMARY KEY,
            started_at TEXT NOT NULL DEFAULT (datetime('now')),
            finished_at TEXT,
            bucket_name TEXT,
            status TEXT DEFAULT 'running'
        )
    """)

    # 2. Add scan_id to groups
    cur.execute("PRAGMA table_info(groups)")
    cols = [r[1] for r in cur.fetchall()]
    if "scan_id" not in cols:
        cur.execute("ALTER TABLE groups ADD COLUMN scan_id INTEGER REFERENCES scans(id)")

    # 3. Add size to objects
    cur.execute("PRAGMA table_info(objects)")
    cols = [r[1] for r in cur.fetchall()]
    if "size" not in cols:
        cur.execute("ALTER TABLE objects ADD COLUMN size INTEGER")

    conn.commit()
    conn.close()
    print(f"Migration complete: {db_path}")


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else DB_PATH
    migrate(path)
