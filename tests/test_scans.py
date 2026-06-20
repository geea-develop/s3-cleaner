"""Tests for scan_store — per-scan DB architecture."""
import pytest
from pathlib import Path

import scan_store as store


@pytest.fixture
def db_dir(tmp_path):
    return tmp_path


class TestRegistry:
    def test_init_creates_scans_table(self, db_dir):
        conn = store.init_registry(db_dir)
        cur = conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = {r[0] for r in cur.fetchall()}
        assert "scans" in tables
        assert "deletions" in tables
        conn.close()

    def test_start_and_finish_scan(self, db_dir):
        reg = store.init_registry(db_dir)
        scan_id = store.start_scan(reg, "my-bucket")
        assert isinstance(scan_id, int)

        cur = reg.execute("SELECT status, bucket_name FROM scans WHERE id = ?", (scan_id,))
        assert cur.fetchone() == ("running", "my-bucket")

        store.finish_scan(reg, scan_id)
        cur = reg.execute("SELECT status, finished_at FROM scans WHERE id = ?", (scan_id,))
        row = cur.fetchone()
        assert row[0] == "done"
        assert row[1] is not None
        reg.close()

    def test_single_running_scan_enforced(self, db_dir):
        reg = store.init_registry(db_dir)
        store.start_scan(reg, "a")
        with pytest.raises(RuntimeError, match="already running"):
            store.start_scan(reg, "b")
        reg.close()

    def test_get_running_scan(self, db_dir):
        reg = store.init_registry(db_dir)
        assert store.get_running_scan(reg) is None
        scan_id = store.start_scan(reg)
        assert store.get_running_scan(reg) == scan_id
        store.finish_scan(reg, scan_id)
        assert store.get_running_scan(reg) is None
        reg.close()

    def test_can_start_after_cancel(self, db_dir):
        reg = store.init_registry(db_dir)
        s1 = store.start_scan(reg)
        store.finish_scan(reg, s1, "cancelled")
        s2 = store.start_scan(reg)
        assert s2 != s1
        reg.close()


class TestScanDB:
    def test_init_scan_db_creates_tables(self, db_dir):
        conn = store.init_scan_db(1, db_dir)
        cur = conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = {r[0] for r in cur.fetchall()}
        assert tables == {"buckets", "groups", "objects", "progress"}
        conn.close()

    def test_insert_and_query(self, db_dir):
        conn = store.init_scan_db(1, db_dir)
        bid = store.insert_bucket(conn, "photos")
        gid = store.insert_group(conn, bid, 0)
        store.insert_objects(conn, gid, ["a.jpg", "b.jpg"], [1024, 2048])

        cur = conn.execute("SELECT key, size FROM objects ORDER BY key")
        assert cur.fetchall() == [("a.jpg", 1024), ("b.jpg", 2048)]
        conn.close()

    def test_insert_objects_without_sizes(self, db_dir):
        conn = store.init_scan_db(2, db_dir)
        bid = store.insert_bucket(conn, "bucket")
        gid = store.insert_group(conn, bid, 0)
        store.insert_objects(conn, gid, ["x.txt", "y.txt"])

        cur = conn.execute("SELECT key, size FROM objects ORDER BY key")
        assert cur.fetchall() == [("x.txt", None), ("y.txt", None)]
        conn.close()

    def test_scan_db_path(self, db_dir):
        assert store.scan_db_path(1, db_dir) == db_dir / "scan_001.db"
        assert store.scan_db_path(42, db_dir) == db_dir / "scan_042.db"


class TestResume:
    def test_mark_and_get_completed_buckets(self, db_dir):
        conn = store.init_scan_db(1, db_dir)
        assert store.get_completed_buckets(conn) == set()

        store.mark_bucket_done(conn, "bucket-a")
        store.mark_bucket_done(conn, "bucket-b")
        assert store.get_completed_buckets(conn) == {"bucket-a", "bucket-b"}

        # Idempotent
        store.mark_bucket_done(conn, "bucket-a")
        assert store.get_completed_buckets(conn) == {"bucket-a", "bucket-b"}
        conn.close()


class TestIsolation:
    def test_separate_scan_dbs_are_independent(self, db_dir):
        conn1 = store.init_scan_db(1, db_dir)
        conn2 = store.init_scan_db(2, db_dir)

        bid1 = store.insert_bucket(conn1, "bucket")
        gid1 = store.insert_group(conn1, bid1, 0)
        store.insert_objects(conn1, gid1, ["file1.jpg"], [100])

        # Scan 2 should be empty
        cur = conn2.execute("SELECT COUNT(*) FROM objects")
        assert cur.fetchone()[0] == 0

        conn1.close()
        conn2.close()
