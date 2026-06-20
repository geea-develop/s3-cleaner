"""Migration: convert old single-DB structure to per-scan DB architecture.

If .local/duplicates.db exists (old format), imports its data as scan #1
into the new structure (scans.db + scan_001.db).
"""
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))
import scan_store as store


def migrate(db_dir: Path):
    old_db = db_dir / "duplicates.db"
    if not old_db.exists():
        print("No old duplicates.db found, nothing to migrate.")
        return

    registry = store.init_registry(db_dir)

    # Check if already migrated
    cur = registry.execute("SELECT COUNT(*) FROM scans")
    if cur.fetchone()[0] > 0:
        print("Registry already has scans, skipping migration.")
        registry.close()
        return

    # Create scan #1 from old data
    old_conn = sqlite3.connect(str(old_db))

    # Insert scan record
    registry.execute("INSERT INTO scans (id, started_at, finished_at, status, bucket_name) VALUES (1, datetime('now'), datetime('now'), 'done', 'migrated')")
    registry.commit()

    scan_conn = store.init_scan_db(1, db_dir)

    # Copy buckets
    for row in old_conn.execute("SELECT name FROM buckets"):
        store.insert_bucket(scan_conn, row[0])

    # Copy groups and objects
    for bucket_name, group_index, key, size in old_conn.execute("""
        SELECT b.name, g.group_index, o.key, o.size
        FROM objects o
        JOIN groups g ON o.group_id = g.id
        JOIN buckets b ON g.bucket_id = b.id
        ORDER BY b.name, g.group_index, o.id
    """):
        # Get or create bucket
        bucket_id = store.insert_bucket(scan_conn, bucket_name)
        # Check if group exists
        cur = scan_conn.execute(
            "SELECT id FROM groups WHERE bucket_id = ? AND group_index = ?",
            (bucket_id, group_index),
        )
        row = cur.fetchone()
        if row:
            grp_id = row[0]
        else:
            grp_id = store.insert_group(scan_conn, bucket_id, group_index)
        store.insert_objects(scan_conn, grp_id, [key], [size])

    # Copy deletions to registry
    for row in old_conn.execute("""
        SELECT b.name, d.key, d.deleted_at
        FROM deletions d JOIN buckets b ON d.bucket_id = b.id
    """):
        registry.execute(
            "INSERT INTO deletions (scan_id, bucket, key, deleted_at) VALUES (1, ?, ?, ?)",
            (row[0], row[1], row[2]),
        )
    registry.commit()

    scan_conn.close()
    old_conn.close()
    registry.close()

    # Rename old DB as backup
    old_db.rename(db_dir / "duplicates.db.bak")
    print(f"Migration complete: imported as scan #1, old DB backed up to duplicates.db.bak")


if __name__ == "__main__":
    db_dir = Path(sys.argv[1]) if len(sys.argv) > 1 else store.DEFAULT_DB_DIR
    migrate(db_dir)
