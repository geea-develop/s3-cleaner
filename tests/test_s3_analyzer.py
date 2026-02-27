import os
import sqlite3
import tempfile
import json
import time

import pytest

from s3_analyzer import (
    init_db,
    _insert_bucket,
    _insert_group,
    _insert_objects,
    _insert_deletion,
    ensure_versioning_enabled,
    list_deletions,
)


class DummyS3:
    def __init__(self, status):
        self._status = status

    def get_bucket_versioning(self, Bucket):
        return {"Status": self._status} if self._status is not None else {}


def test_ensure_versioning_enabled_pass():
    s3 = DummyS3("Enabled")
    # should not raise
    ensure_versioning_enabled(s3, "any")


def test_ensure_versioning_enabled_fail():
    s3 = DummyS3("Suspended")
    with pytest.raises(RuntimeError):
        ensure_versioning_enabled(s3, "foo")
    s32 = DummyS3(None)
    with pytest.raises(RuntimeError):
        ensure_versioning_enabled(s32, "bar")


def test_db_schema_and_insert():
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    try:
        conn = init_db(path)
        cur = conn.cursor()
        # verify tables exist
        cur.execute("SELECT name FROM sqlite_master WHERE type='table'")
        names = {row[0] for row in cur.fetchall()}
        assert {"buckets", "groups", "objects", "deletions"}.issubset(names)

        bucket_id = _insert_bucket(conn, "test-bucket")
        assert isinstance(bucket_id, int)
        _insert_deletion(conn, bucket_id, "foo.txt")
        # ensure record inserted
        cur.execute("SELECT bucket_id, key FROM deletions")
        rows = cur.fetchall()
        assert rows == [(bucket_id, "foo.txt")]
    finally:
        conn.close()
        os.unlink(path)

def test_cleanup_records(tmp_path, monkeypatch):
    # populate a database with one duplicate group
    db = tmp_path / "cleanup.db"
    conn = init_db(str(db))
    bucket_id = _insert_bucket(conn, "bucket1")
    grp_id = _insert_group(conn, bucket_id, 0)
    _insert_objects(conn, grp_id, ["keep", "del1", "del2"])
    conn.close()

    # stub out hashing and S3 client
    import s3_duplicate_finder as dup_module
    monkeypatch.setattr(dup_module, "full_hash", lambda s3, b, k, stats=None: "samehash")

    class FakeS3:
        def delete_object(self, Bucket, Key):
            # pretend to succeed
            pass

        def get_bucket_versioning(self, Bucket):
            return {"Status": "Enabled"}

    monkeypatch.setattr(dup_module, "make_s3_client", lambda profile, region: FakeS3())

    # run cleanup command with logging enabled
    logf = tmp_path / "deleted.jsonl"
    import argparse
    args = argparse.Namespace(
        db=str(db),
        bucket=None,
        profile=None,
        region=None,
        dry_run=False,
        yes=True,
        keep="first",
        log_file=str(logf),
    )
    from s3_analyzer import run_cleanup
    run_cleanup(args)

    # verify deletion entries in sqlite
    conn = sqlite3.connect(str(db))
    cur = conn.cursor()
    cur.execute("SELECT key FROM deletions ORDER BY key")
    keys = [r[0] for r in cur.fetchall()]
    conn.close()
    assert keys == ["del1", "del2"]

    # verify log file written
    with open(logf) as lf:
        lines = [json.loads(l) for l in lf]
    assert {l["key"] for l in lines} == {"del1", "del2"}

def test_cleanup_skips_unversioned(tmp_path, monkeypatch, caplog):
    # db with one group but S3 will report no versioning
    db = tmp_path / "skip.db"
    conn = init_db(str(db))
    bucket_id = _insert_bucket(conn, "buck")
    grp_id = _insert_group(conn, bucket_id, 0)
    _insert_objects(conn, grp_id, ["keep", "del"])
    conn.close()

    import s3_duplicate_finder as dup_module
    class BadS3:
        def get_bucket_versioning(self, Bucket):
            return {"Status": "Suspended"}
    monkeypatch.setattr(dup_module, "make_s3_client", lambda p, r: BadS3())
    monkeypatch.setattr(dup_module, "full_hash", lambda s3, b, k, stats=None: "x")

    import argparse
    args = argparse.Namespace(
        db=str(db),
        bucket=None,
        profile=None,
        region=None,
        dry_run=False,
        yes=True,
        keep="first",
        log_file=None,
    )
    from s3_analyzer import run_cleanup
    run_cleanup(args)

    assert "skipping bucket buck" in caplog.text
    conn = sqlite3.connect(str(db))
    cur = conn.cursor()
    cur.execute("SELECT count(*) FROM deletions")
    assert cur.fetchone()[0] == 0
    conn.close()
def test_list_deletions_output(tmp_path, capsys):
    db = tmp_path / "d.db"
    conn = init_db(str(db))
    bucket_id = _insert_bucket(conn, "a")
    _insert_deletion(conn, bucket_id, "one")
    _insert_deletion(conn, bucket_id, "two")
    conn.close()
    # capturing printed output
    list_deletions(str(db), None)
    captured = capsys.readouterr()
    assert "a/one" in captured.out
    assert "a/two" in captured.out


def test_cleanup_keep_last(tmp_path, monkeypatch):
    db = tmp_path / "cleanup.db"
    conn = init_db(str(db))
    bucket_id = _insert_bucket(conn, "bucket2")
    grp_id = _insert_group(conn, bucket_id, 0)
    # With keep="last", 'keep_me' should be kept, 'del1' and 'del2' deleted
    _insert_objects(conn, grp_id, ["del1", "del2", "keep_me"])
    conn.close()

    import s3_duplicate_finder as dup_module
    monkeypatch.setattr(dup_module, "full_hash", lambda s3, b, k, stats=None: "samehash")

    deleted_keys = []
    class FakeS3:
        def delete_object(self, Bucket, Key):
            deleted_keys.append(Key)

        def get_bucket_versioning(self, Bucket):
            return {"Status": "Enabled"}

    monkeypatch.setattr(dup_module, "make_s3_client", lambda profile, region: FakeS3())

    import argparse
    from s3_analyzer import run_cleanup
    args = argparse.Namespace(
        db=str(db),
        bucket=None,
        profile=None,
        region=None,
        dry_run=False,
        yes=True,
        keep="last",
        log_file=None,
    )
    run_cleanup(args)

    assert set(deleted_keys) == {"del1", "del2"}

    conn = sqlite3.connect(str(db))
    cur = conn.cursor()
    cur.execute("SELECT key FROM deletions ORDER BY key")
    db_deleted_keys = [r[0] for r in cur.fetchall()]
    conn.close()
    assert set(db_deleted_keys) == {"del1", "del2"}


def test_cleanup_dry_run(tmp_path, monkeypatch, capsys):
    db = tmp_path / "cleanup.db"
    conn = init_db(str(db))
    bucket_id = _insert_bucket(conn, "bucket3")
    grp_id = _insert_group(conn, bucket_id, 0)
    _insert_objects(conn, grp_id, ["keep", "del1", "del2"])
    conn.close()

    import s3_duplicate_finder as dup_module
    monkeypatch.setattr(dup_module, "full_hash", lambda s3, b, k, stats=None: "samehash")

    deleted_keys = []
    class FakeS3:
        def delete_object(self, Bucket, Key):
            deleted_keys.append(Key)

        def get_bucket_versioning(self, Bucket):
            return {"Status": "Enabled"}

    monkeypatch.setattr(dup_module, "make_s3_client", lambda profile, region: FakeS3())

    import argparse
    from s3_analyzer import run_cleanup
    args = argparse.Namespace(
        db=str(db),
        bucket=None,
        profile=None,
        region=None,
        dry_run=True,
        yes=True,
        keep="first",
        log_file=None,
    )
    run_cleanup(args)

    # Dry run should not delete anything
    assert len(deleted_keys) == 0

    conn = sqlite3.connect(str(db))
    cur = conn.cursor()
    cur.execute("SELECT key FROM deletions")
    db_deleted_keys = [r[0] for r in cur.fetchall()]
    conn.close()
    assert len(db_deleted_keys) == 0

    out = capsys.readouterr().out
    assert "would delete: del1" in out
    assert "would delete: del2" in out


def test_cleanup_mismatch(tmp_path, monkeypatch, capsys):
    db = tmp_path / "cleanup.db"
    conn = init_db(str(db))
    bucket_id = _insert_bucket(conn, "bucket4")
    grp_id = _insert_group(conn, bucket_id, 0)
    _insert_objects(conn, grp_id, ["keep", "mismatch1", "del2"])
    conn.close()

    import s3_duplicate_finder as dup_module
    def fake_full_hash(s3, b, k, stats=None):
        if k == "mismatch1":
            return "differenthash"
        return "samehash"
    
    monkeypatch.setattr(dup_module, "full_hash", fake_full_hash)

    deleted_keys = []
    class FakeS3:
        def delete_object(self, Bucket, Key):
            deleted_keys.append(Key)

        def get_bucket_versioning(self, Bucket):
            return {"Status": "Enabled"}

    monkeypatch.setattr(dup_module, "make_s3_client", lambda profile, region: FakeS3())

    import argparse
    from s3_analyzer import run_cleanup
    args = argparse.Namespace(
        db=str(db),
        bucket=None,
        profile=None,
        region=None,
        dry_run=False,
        yes=True,
        keep="first",
        log_file=None,
    )
    run_cleanup(args)

    # The mismatched key "mismatch1" should NOT be deleted. "del2" matches, so it should be deleted.
    assert set(deleted_keys) == {"del2"}

    conn = sqlite3.connect(str(db))
    cur = conn.cursor()
    cur.execute("SELECT key FROM deletions")
    db_deleted_keys = [r[0] for r in cur.fetchall()]
    conn.close()
    assert set(db_deleted_keys) == {"del2"}

    out = capsys.readouterr().out
    assert "WARNING: content mismatch" in out
    assert "mismatch1" in out
