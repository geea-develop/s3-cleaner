#!/usr/bin/env python3
"""Small, KISS entrypoint to run S3 analysis tasks.

This keeps orchestration separate from individual analysis modules
like `s3_duplicate_finder.py` so we can add more functionality later.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import time
from pathlib import Path
from typing import Dict, List

from dotenv import load_dotenv
from botocore.exceptions import ClientError

load_dotenv()

import s3_duplicate_finder as dup

def _env_list(name: str) -> List[str] | None:
    v = os.getenv(name)
    if not v:
        return None
    return [p.strip() for p in v.split(",") if p.strip()]


def _env_bool(name: str, default: bool = False) -> bool:
    v = os.getenv(name)
    if v is None:
        return default
    return v.lower() in ("1", "true", "yes", "on")


def estimate_cost(stats: Dict[str, int]) -> Dict[str, float]:
    p_get_1000, p_list_1000, p_gb = dup.read_price_env()
    list_calls = stats.get("list_calls", 0)
    get_calls = stats.get("get_calls", 0)
    bytes_read = stats.get("bytes_read", 0)

    cost_list = (list_calls / 1000.0) * p_list_1000
    cost_get = (get_calls / 1000.0) * p_get_1000
    cost_data = (bytes_read / 1e9) * p_gb
    total = cost_list + cost_get + cost_data
    return {
        "list_calls": list_calls,
        "get_calls": get_calls,
        "bytes_read": bytes_read,
        "cost_list": cost_list,
        "cost_get": cost_get,
        "cost_data_gb": bytes_read / 1e9,
        "cost_data": cost_data,
        "estimated_total": total,
    }



# --- database helpers -------------------------------------------------------
import sqlite3
from sqlite3 import Connection


def init_db(path: str) -> Connection:
    """Create a sqlite database and return the connection.

    Tables:
      buckets(id, name)
      scans(id, started_at, finished_at, bucket_name, status)
      groups(id, bucket_id, group_index, scan_id)
      objects(id, group_id, key, size)
      deletions(id, bucket_id, object_id, key, deleted_at)
    """
    conn = sqlite3.connect(path)
    cur = conn.cursor()
    cur.executescript(
        """
        CREATE TABLE IF NOT EXISTS buckets (
            id INTEGER PRIMARY KEY,
            name TEXT UNIQUE
        );
        CREATE TABLE IF NOT EXISTS scans (
            id INTEGER PRIMARY KEY,
            started_at TEXT NOT NULL DEFAULT (datetime('now')),
            finished_at TEXT,
            bucket_name TEXT,
            status TEXT DEFAULT 'running'
        );
        CREATE TABLE IF NOT EXISTS groups (
            id INTEGER PRIMARY KEY,
            bucket_id INTEGER NOT NULL,
            group_index INTEGER NOT NULL,
            scan_id INTEGER REFERENCES scans(id),
            FOREIGN KEY(bucket_id) REFERENCES buckets(id)
        );
        CREATE TABLE IF NOT EXISTS objects (
            id INTEGER PRIMARY KEY,
            group_id INTEGER NOT NULL,
            key TEXT NOT NULL,
            size INTEGER,
            FOREIGN KEY(group_id) REFERENCES groups(id)
        );
        CREATE TABLE IF NOT EXISTS deletions (
            id INTEGER PRIMARY KEY,
            bucket_id INTEGER NOT NULL,
            object_id INTEGER,
            key TEXT NOT NULL,
            deleted_at TEXT NOT NULL,
            FOREIGN KEY(bucket_id) REFERENCES buckets(id),
            FOREIGN KEY(object_id) REFERENCES objects(id)
        );
        """
    )
    # lightweight migrations for older databases
    cur.execute("PRAGMA table_info(deletions)")
    cols = [row[1] for row in cur.fetchall()]
    if "object_id" not in cols:
        cur.execute("ALTER TABLE deletions ADD COLUMN object_id INTEGER")
    cur.execute("PRAGMA table_info(objects)")
    cols = [row[1] for row in cur.fetchall()]
    if "size" not in cols:
        cur.execute("ALTER TABLE objects ADD COLUMN size INTEGER")
    cur.execute("PRAGMA table_info(groups)")
    cols = [row[1] for row in cur.fetchall()]
    if "scan_id" not in cols:
        cur.execute("ALTER TABLE groups ADD COLUMN scan_id INTEGER REFERENCES scans(id)")
    conn.commit()
    return conn


def _insert_bucket(conn: Connection, name: str) -> int:
    cur = conn.cursor()
    cur.execute("INSERT OR IGNORE INTO buckets (name) VALUES (?)", (name,))
    conn.commit()
    cur.execute("SELECT id FROM buckets WHERE name = ?", (name,))
    return cur.fetchone()[0]


def _insert_group(conn: Connection, bucket_id: int, idx: int, scan_id: int | None = None) -> int:
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO groups (bucket_id, group_index, scan_id) VALUES (?, ?, ?)",
        (bucket_id, idx, scan_id),
    )
    conn.commit()
    return cur.lastrowid


def _insert_objects(conn: Connection, group_id: int, keys: list[str], sizes: list[int | None] | None = None) -> None:
    cur = conn.cursor()
    if sizes:
        cur.executemany(
            "INSERT INTO objects (group_id, key, size) VALUES (?, ?, ?)",
            [(group_id, k, s) for k, s in zip(keys, sizes)],
        )
    else:
        cur.executemany(
            "INSERT INTO objects (group_id, key) VALUES (?, ?)",
            [(group_id, k) for k in keys],
        )
    conn.commit()


def _insert_deletion(conn: Connection, bucket_id: int, key: str, object_id: int | None = None) -> None:
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO deletions (bucket_id, object_id, key, deleted_at) VALUES (?, ?, ?, datetime('now'))",
        (bucket_id, object_id, key),
    )
    conn.commit()


# ---------------------------------------------------------------------------

def _get_running_scan(conn: Connection) -> int | None:
    cur = conn.cursor()
    cur.execute("SELECT id FROM scans WHERE status = 'running' ORDER BY id DESC LIMIT 1")
    row = cur.fetchone()
    return row[0] if row else None


def _start_scan(conn: Connection, bucket_name: str | None = None) -> int:
    # Enforce single running scan
    existing = _get_running_scan(conn)
    if existing:
        raise RuntimeError(f"Scan #{existing} is already running. Resume it or cancel before starting a new one.")
    cur = conn.cursor()
    cur.execute("INSERT INTO scans (bucket_name) VALUES (?)", (bucket_name,))
    conn.commit()
    return cur.lastrowid


def _finish_scan(conn: Connection, scan_id: int, status: str = "done") -> None:
    cur = conn.cursor()
    cur.execute("UPDATE scans SET finished_at = datetime('now'), status = ? WHERE id = ?", (status, scan_id))
    conn.commit()


def _get_scanned_buckets(conn: Connection, scan_id: int) -> set[str]:
    """Return bucket names already processed in this scan (for resume)."""
    cur = conn.cursor()
    cur.execute("""
        SELECT DISTINCT b.name FROM groups g
        JOIN buckets b ON g.bucket_id = b.id
        WHERE g.scan_id = ?
    """, (scan_id,))
    return {row[0] for row in cur.fetchall()}


# ---------------------------------------------------------------------------

def ensure_versioning_enabled(s3, bucket: str) -> None:
    """Raise if the given bucket does not have versioning enabled.

    We perform this check before any non‑destructive or destructive work.  The
    tool assumes versioning so that deletions can be audited / rolled back if
    necessary.  Calling code should catch the exception if it wants to skip.
    """
    resp = s3.get_bucket_versioning(Bucket=bucket)
    status = resp.get("Status")
    if status != "Enabled":
        raise RuntimeError(f"bucket {bucket!r} has versioning={status!r}; enable versioning before running")


def run_duplicates(args):
    """Scan for duplicates using per-scan DB architecture."""
    import scan_store as store
    from pathlib import Path

    s3 = dup.make_s3_client(args.profile, args.region)
    buckets = args.buckets
    if not buckets:
        resp = s3.list_buckets()
        buckets = [b["Name"] for b in resp.get("Buckets", [])]

    db_dir = Path(args.db)
    db_dir.mkdir(parents=True, exist_ok=True)
    registry = store.init_registry(db_dir)

    # Resume or start new scan
    resume = getattr(args, "resume", False)
    scan_id = store.get_running_scan(registry) if resume else None
    if scan_id:
        scan_conn = store.init_scan_db(scan_id, db_dir)
        already_done = store.get_completed_buckets(scan_conn)
        logging.info("Resuming scan #%d (%d buckets already done)", scan_id, len(already_done))
    else:
        scan_id = store.start_scan(registry, ",".join(buckets) if buckets else None)
        scan_conn = store.init_scan_db(scan_id, db_dir)
        already_done = set()

    stats: Dict[str, int] = {}
    t0 = time.time()
    total_buckets = len(buckets)
    try:
        for bi, bucket in enumerate(buckets):
            if bucket in already_done:
                logging.info("[%d/%d] Skipping bucket %s (already scanned)", bi+1, total_buckets, bucket)
                continue

            logging.info("[%d/%d] checking versioning for bucket %s", bi+1, total_buckets, bucket)
            try:
                ensure_versioning_enabled(s3, bucket)
            except Exception as exc:
                logging.error("[%d/%d] skipping bucket %s: %s", bi+1, total_buckets, bucket, exc)
                continue

            logging.info("[%d/%d] Scanning bucket %s", bi+1, total_buckets, bucket)
            r = dup.find_duplicates_for_bucket(
                s3,
                bucket,
                args.prefix,
                args.concurrency,
                stats=stats,
                dry_run=args.dry_run,
                max_kb=args.max_kb,
                min_kb=args.min_kb,
            )

            if r.get("duplicates"):
                bucket_id = store.insert_bucket(scan_conn, bucket)
                for idx, grp in enumerate(r["duplicates"]):
                    keys = [item["key"] if isinstance(item, dict) else item for item in grp]
                    sizes = [item["size"] if isinstance(item, dict) else None for item in grp]
                    grp_id = store.insert_group(scan_conn, bucket_id, idx)
                    store.insert_objects(scan_conn, grp_id, keys, sizes)

            dup_count = len(r.get("duplicates", []))
            obj_count = stats.get("listed_objects", 0)
            elapsed_so_far = time.time() - t0
            logging.info("[%d/%d] ✓ %s done — %d objects listed, %d duplicate groups found (%.1fs elapsed)",
                         bi+1, total_buckets, bucket, obj_count, dup_count, elapsed_so_far)
            store.mark_bucket_done(scan_conn, bucket)
    except (KeyboardInterrupt, Exception) as exc:
        logging.warning("Scan #%d interrupted: %s. Resume with --resume.", scan_id, exc)
        scan_conn.close()
        raise

    elapsed = time.time() - t0
    store.finish_scan(registry, scan_id)
    scan_conn.close()
    cost = estimate_cost(stats)

    logging.info("Run finished in %.2fs", elapsed)
    logging.info("Statistics: %s", json.dumps(stats))
    logging.info("Estimated Cost: $%.4f (List=$%.4f, Get=$%.4f, Data[GB]=%.4f)", 
                 cost["estimated_total"], cost["cost_list"], cost["cost_get"], cost["cost_data_gb"])
    logging.info("Duplicate keys persisted to database: %s", args.db)


# helpers for new commands --------------------------------------------------

def load_json_into_db(db_path: str, json_path: str) -> None:
    """Read results json and insert into sqlite."""
    conn = init_db(db_path)
    with open(json_path) as f:
        data = json.load(f)
    results = data.get("results", data)  # some exports may not have wrapper
    for bucket, info in results.items():
        dups = info.get("duplicates") or []
        if not dups:
            continue
        bucket_id = _insert_bucket(conn, bucket)
        for idx, grp in enumerate(dups):
            grp_id = _insert_group(conn, bucket_id, idx)
            _insert_objects(conn, grp_id, grp)
    conn.close()
    logging.info("Loaded %s groups from %s into %s", sum(len(info.get("duplicates", [])) for info in results.values()), json_path, db_path)


def list_db(db_path: str, bucket: str | None = None) -> None:
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    q = (
        "SELECT b.name, g.group_index, o.key "
        "FROM buckets b "
        "JOIN groups g ON g.bucket_id = b.id "
        "JOIN objects o ON o.group_id = g.id"
    )
    params: list = []
    if bucket:
        q += " WHERE b.name = ?"
        params.append(bucket)
    q += " ORDER BY b.name, g.group_index, o.id"
    cur.execute(q, params)
    last_bucket = None
    last_group = None
    for name, group_idx, key in cur:
        if name != last_bucket or group_idx != last_group:
            print(f"\nBucket {name} group {group_idx}:")
            last_bucket, last_group = name, group_idx
        print(f"  {key}")
    conn.close()

def list_deletions(db_path: str, bucket: str | None = None) -> None:
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    q = (
        "SELECT b.name, d.key, d.deleted_at "
        "FROM deletions d "
        "JOIN buckets b ON d.bucket_id = b.id"
    )
    params: list = []
    if bucket:
        q += " WHERE b.name = ?"
        params.append(bucket)
    q += " ORDER BY d.deleted_at"
    cur.execute(q, params)
    for name, key, deleted_at in cur:
        print(f"{deleted_at} {name}/{key}")
    conn.close()


def report_stats(db_path: str, bucket: str | None = None) -> None:
    """Print basic statistics about deletions stored in the database."""
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()

    # total deleted rows (regardless of whether object_id is present)
    q_total = "SELECT COUNT(*) FROM deletions d JOIN buckets b ON d.bucket_id = b.id"
    params: list = []
    if bucket:
        q_total += " WHERE b.name = ?"
        params.append(bucket)
    cur.execute(q_total, params)
    total_deleted = cur.fetchone()[0]

    # rows that have an object_id we can tie back to groups
    q_with_obj = (
        "SELECT COUNT(*) "
        "FROM deletions d "
        "JOIN buckets b ON d.bucket_id = b.id "
        "WHERE d.object_id IS NOT NULL"
    )
    params_with_obj: list = []
    if bucket:
        q_with_obj += " AND b.name = ?"
        params_with_obj.append(bucket)
    cur.execute(q_with_obj, params_with_obj)
    deleted_with_object = cur.fetchone()[0]

    print(f"Total deleted objects recorded: {total_deleted}")
    print(f"Deleted objects linked to groups (with object_id): {deleted_with_object}")

    # per-group stats using object_id linkage
    q_groups = (
        "SELECT b.name, g.group_index, COUNT(d.id) AS deleted_count "
        "FROM deletions d "
        "JOIN objects o ON d.object_id = o.id "
        "JOIN groups g ON o.group_id = g.id "
        "JOIN buckets b ON g.bucket_id = b.id "
    )
    params_groups: list = []
    if bucket:
        q_groups += "WHERE b.name = ? "
        params_groups.append(bucket)
    q_groups += "GROUP BY b.name, g.group_index ORDER BY b.name, g.group_index"
    cur.execute(q_groups, params_groups)

    group_rows = cur.fetchall()
    total_groups_fixed = len(group_rows)
    print(f"Total groups with at least one deletion: {total_groups_fixed}")
    if group_rows:
        print("\nDeleted objects per group:")
        for name, group_idx, deleted_count in group_rows:
            print(f"  {name} group {group_idx}: {deleted_count} deleted")

    conn.close()


def run_cleanup(args) -> None:
    # Resolve DB path: if --db is a directory, use latest completed scan DB
    db_path = Path(args.db)
    _use_registry = False
    if db_path.is_dir():
        import scan_store
        reg = scan_store.init_registry(db_path)
        row = reg.execute(
            "SELECT id FROM scans WHERE status='done' ORDER BY id DESC LIMIT 1"
        ).fetchone()
        if row is None:
            row = reg.execute(
                "SELECT id FROM scans WHERE status IN ('done','cancelled') ORDER BY id DESC LIMIT 1"
            ).fetchone()
        if row is None:
            logging.error("No completed scans found in %s", db_path)
            return
        scan_db_path = db_path / f"scan_{row[0]:03d}.db"
        conn = sqlite3.connect(str(scan_db_path))
        del_conn = reg
        _use_registry = True
    else:
        conn = init_db(str(db_path))
        del_conn = conn
    cur = conn.cursor()

    # build a map of already deleted keys per bucket so reruns can skip them
    if _use_registry:
        del_q = "SELECT bucket, key FROM deletions"
        del_params: list = []
        if args.bucket:
            del_q += " WHERE bucket = ?"
            del_params.append(args.bucket)
    else:
        del_q = (
            "SELECT b.name, d.key "
            "FROM deletions d "
            "JOIN buckets b ON d.bucket_id = b.id"
        )
        del_params = []
        if args.bucket:
            del_q += " WHERE b.name = ?"
            del_params.append(args.bucket)
    del_cur = del_conn.execute(del_q, del_params)
    deleted_by_bucket: Dict[str, set[str]] = {}
    for name, key in del_cur:
        deleted_by_bucket.setdefault(name, set()).add(key)

    q = (
        "SELECT b.name, g.group_index, o.key, o.id "
        "FROM buckets b "
        "JOIN groups g ON g.bucket_id = b.id "
        "JOIN objects o ON o.group_id = g.id"
    )
    params: list = []
    if args.bucket:
        q += " WHERE b.name = ?"
        params.append(args.bucket)
    q += " ORDER BY b.name, g.group_index, o.id"
    cur.execute(q, params)

    # build in-memory structure; leave connection open so we can record deletions
    by_bucket: Dict[str, Dict[int, list[str]]] = {}
    object_ids: Dict[tuple[str, int, str], int] = {}
    for name, grp_idx, key, obj_id in cur:
        # skip keys we've already successfully deleted in prior runs
        if key in deleted_by_bucket.get(name, set()):
            continue
        by_bucket.setdefault(name, {}).setdefault(grp_idx, []).append(key)
        object_ids[(name, grp_idx, key)] = obj_id
    # don't close conn yet; we'll use it below to log deletions

    s3 = dup.make_s3_client(args.profile, args.region)

    for bucket, groups in by_bucket.items():
        # ensure versioning is enabled before we start any destructive work
        try:
            ensure_versioning_enabled(s3, bucket)
        except Exception as exc:  # pragma: no cover
            logging.error("skipping bucket %s: %s", bucket, exc)
            continue

        for grp_idx, keys in groups.items():
            if len(keys) < 2:
                continue
            if args.keep == "first":
                keep_key = keys[0]
            else:
                keep_key = keys[-1]
            to_delete = [k for k in keys if k != keep_key]
            if not to_delete:
                continue

            # always verify content hashes before deleting to avoid accidents
            try:
                base_hash = dup.full_hash(s3, bucket, keep_key)
            except ClientError as exc:
                code = exc.response.get("Error", {}).get("Code")
                if code == "NoSuchKey":
                    logging.warning(
                        "keeping key %s in bucket %s is missing (NoSuchKey); "
                        "skipping group %s",
                        keep_key,
                        bucket,
                        grp_idx,
                    )
                    continue
                raise
            mismatches = []
            good_delete = []
            for key in to_delete:
                try:
                    h = dup.full_hash(s3, bucket, key)
                except ClientError as exc:
                    code = exc.response.get("Error", {}).get("Code")
                    if code == "NoSuchKey":
                        logging.info(
                            "key %s in bucket %s already missing (NoSuchKey); "
                            "treating as not deletable",
                            key,
                            bucket,
                        )
                        continue
                    raise
                if h != base_hash:
                    mismatches.append(key)
                else:
                    good_delete.append(key)
            if mismatches:
                print(
                    f"WARNING: content mismatch in bucket {bucket} group {grp_idx}; "
                    f"skipping {len(mismatches)} keys"
                )
                for k in mismatches:
                    print(f"  mismatch: {k}")
            to_delete = good_delete
            if not to_delete:
                continue

            print(f"Bucket {bucket} group {grp_idx}: keeping {keep_key}, deleting {len(to_delete)} items")
            for key in to_delete:
                if args.dry_run:
                    print(f"  would delete: {key}")
                else:
                    if not args.yes:
                        ans = input(f"Delete {bucket}/{key}? [y/N] ").strip().lower()
                        if ans not in ("y", "yes"):
                            print("  skipped")
                            continue
                    logging.info("Deleting %s/%s", bucket, key)
                    try:
                        s3.delete_object(Bucket=bucket, Key=key)
                    except ClientError as exc:
                        code = exc.response.get("Error", {}).get("Code")
                        if code == "NoSuchKey":
                            logging.info(
                                "key %s in bucket %s already missing during delete (NoSuchKey); "
                                "recording as deleted",
                                key,
                                bucket,
                            )
                        else:
                            logging.exception("Error deleting %s/%s", bucket, key)
                            continue

                    # record successful (or already-missing) deletion in database
                    if _use_registry:
                        del_conn.execute(
                            "INSERT INTO deletions (bucket, key) VALUES (?, ?)",
                            (bucket, key),
                        )
                        del_conn.commit()
                    else:
                        bucket_id = _insert_bucket(del_conn, bucket)
                        obj_id = object_ids.get((bucket, grp_idx, key))
                        _insert_deletion(del_conn, bucket_id, key, obj_id)
        # end deletion loop
        # final check to confirm versioning is still enabled (should be a no-op)
        try:
            ensure_versioning_enabled(s3, bucket)
        except Exception as exc:  # pragma: no cover
            logging.error("bucket %s had versioning disabled after cleanup: %s", bucket, exc)
    # once all buckets processed, close database connection
    conn.close()


def _restore_single_object(s3, bucket: str, key: str, dry_run: bool = False) -> bool:
    """Remove the latest delete marker for a given key, if present.

    Returns True if a delete marker was removed (object restored), False otherwise.
    """
    paginator = s3.get_paginator("list_object_versions")
    latest_delete_marker = None
    for page in paginator.paginate(Bucket=bucket, Prefix=key):
        for dm in page.get("DeleteMarkers", []):
            if dm.get("Key") == key and dm.get("IsLatest"):
                latest_delete_marker = dm
                break
        if latest_delete_marker:
            break

    if not latest_delete_marker:
        logging.info("no latest delete marker found for %s/%s; skipping", bucket, key)
        return False

    version_id = latest_delete_marker["VersionId"]
    if dry_run:
        print(f"would remove delete marker for {bucket}/{key} (version {version_id})")
        return True

    logging.info(
        "removing delete marker for %s/%s (version %s)", bucket, key, version_id
    )
    s3.delete_object(Bucket=bucket, Key=key, VersionId=version_id)
    return True


def run_restore(args) -> None:
    """Restore objects that were previously deleted, using the deletions table."""
    conn = init_db(args.db)
    cur = conn.cursor()

    q = (
        "SELECT b.name, d.key, d.deleted_at "
        "FROM deletions d "
        "JOIN buckets b ON d.bucket_id = b.id"
    )
    params: list = []
    if args.bucket:
        q += " WHERE b.name = ?"
        params.append(args.bucket)
    q += " ORDER BY d.deleted_at"
    cur.execute(q, params)

    # group keys per bucket and deduplicate keys so we only try once per key
    to_restore: Dict[str, set[str]] = {}
    for name, key, _deleted_at in cur:
        to_restore.setdefault(name, set()).add(key)

    if not to_restore:
        logging.info("no deletions found in database to restore")
        conn.close()
        return

    s3 = dup.make_s3_client(args.profile, args.region)

    for bucket, keys in to_restore.items():
        try:
            ensure_versioning_enabled(s3, bucket)
        except Exception as exc:  # pragma: no cover
            logging.error("skipping restore for bucket %s: %s", bucket, exc)
            continue

        print(f"Restoring {len(keys)} keys in bucket {bucket}")
        for key in sorted(keys):
            if not args.yes and not args.dry_run:
                ans = input(f"Restore {bucket}/{key}? [y/N] ").strip().lower()
                if ans not in ("y", "yes"):
                    print("  skipped")
                    continue
            try:
                restored = _restore_single_object(s3, bucket, key, dry_run=args.dry_run)
            except ClientError:
                logging.exception("error while trying to restore %s/%s", bucket, key)
                continue
            if restored and not args.dry_run:
                print(f"  restored: {key}")
            elif restored and args.dry_run:
                print(f"  would restore: {key}")

    conn.close()


def main():
    # defaults from env
    buckets_def = _env_list("S3_BUCKETS")
    prefix_def = os.getenv("S3_PREFIX")
    profile_def = os.getenv("S3_PROFILE") or os.getenv("AWS_PROFILE")
    region_def = os.getenv("S3_REGION") or os.getenv("AWS_DEFAULT_REGION")
    concurrency_def = int(os.getenv("S3_CONCURRENCY", os.getenv("CONCURRENCY", "8")))
    verbose_def = _env_bool("S3_VERBOSE", False)
    dry_run_def = _env_bool("S3_DRY_RUN", False)
    max_kb_def = int(os.getenv("S3_MAX_KB")) if os.getenv("S3_MAX_KB") else None
    min_kb_def = int(os.getenv("S3_MIN_KB")) if os.getenv("S3_MIN_KB") else None

    parser = argparse.ArgumentParser(prog="s3_analyzer", description="S3 analysis orchestration (KISS)")
    sub = parser.add_subparsers(dest="cmd", required=True)

    dup_p = sub.add_parser("duplicates", help="Find duplicate objects in buckets")
    dup_p.add_argument("--buckets", "-b", nargs="+", help="Buckets to scan; if omitted scans all buckets", default=buckets_def)
    dup_p.add_argument("--prefix", help="Only scan keys with this prefix", default=prefix_def)
    dup_p.add_argument("--profile", help="AWS profile name (overrides .env)", default=profile_def)
    dup_p.add_argument("--region", help="AWS region for client (overrides .env)", default=region_def)
    dup_p.add_argument("--concurrency", type=int, default=concurrency_def)
    dup_p.add_argument("--verbose", action="store_true", default=verbose_def, help="Enable debug logging")
    dup_p.add_argument("--dry-run", action="store_true", default=dry_run_def, help="Do not perform GETs; list+ETag only")
    # threshold arguments accept kilobytes (KB)
    dup_p.add_argument(
        "--max-kb",
        type=int,
        default=max_kb_def,
        help="Skip files larger than this threshold (kilobytes; 1024 = 1 MB).",
    )
    dup_p.add_argument(
        "--min-kb",
        type=int,
        default=min_kb_def,
        help="Skip files smaller than this threshold (kilobytes; 1024 = 1 MB).",
    )
    dup_p.add_argument("--db", required=True, help="Path to data directory for scan databases")
    dup_p.add_argument("--resume", action="store_true", help="Resume a previously interrupted scan")

    # database manipulation subcommands
    db_p = sub.add_parser("db-init", help="Create/initialize sqlite database schema")
    db_p.add_argument("--db", required=True, help="Path to sqlite file")

    db_list_p = sub.add_parser("db-list", help="List duplicate groups currently stored in sqlite")
    db_list_p.add_argument("--db", required=True, help="Path to sqlite file")
    db_list_p.add_argument("--bucket", help="Only show groups for this bucket")

    db_del_p = sub.add_parser("db-deletions", help="List deletion history from database")
    db_del_p.add_argument("--db", required=True, help="Path to sqlite file")
    db_del_p.add_argument("--bucket", help="Only show deletions for this bucket")

    report_p = sub.add_parser("report", help="Show basic statistics about duplicate cleanup")
    report_p.add_argument("--db", required=True, help="Path to sqlite file")
    report_p.add_argument("--bucket", help="Only show stats for this bucket")

    cleanup_p = sub.add_parser("cleanup", help="Delete duplicate objects using data in sqlite")
    cleanup_p.add_argument("--db", required=True, help="Path to sqlite file")
    cleanup_p.add_argument("--bucket", help="Only clean a single bucket")
    cleanup_p.add_argument("--profile", help="AWS profile name (overrides .env)", default=profile_def)
    cleanup_p.add_argument("--region", help="AWS region for client (overrides .env)", default=region_def)
    cleanup_p.add_argument("--dry-run", action="store_true", help="Don't actually delete, just print what would be removed")
    cleanup_p.add_argument("--yes", action="store_true", help="Assume yes to all deletions")
    cleanup_p.add_argument("--keep", choices=["first","last"], default="first", help="Which key in a duplicate group to keep")

    restore_p = sub.add_parser("restore", help="Restore objects listed in deletions table using S3 versioning")
    restore_p.add_argument("--db", required=True, help="Path to sqlite file")
    restore_p.add_argument("--bucket", help="Only restore objects for this bucket")
    restore_p.add_argument("--profile", help="AWS profile name (overrides .env)", default=profile_def)
    restore_p.add_argument("--region", help="AWS region for client (overrides .env)", default=region_def)
    restore_p.add_argument("--dry-run", action="store_true", help="Don't actually restore, just print what would be done")
    restore_p.add_argument("--yes", action="store_true", help="Assume yes to all restores")

    args = parser.parse_args()
    level = logging.DEBUG if getattr(args, "verbose", False) else logging.INFO
    logging.basicConfig(level=level, format="%(levelname)s: %(message)s")
    # Suppress noisy third-party loggers even in verbose mode
    logging.getLogger("boto3").setLevel(logging.WARNING)
    logging.getLogger("botocore").setLevel(logging.WARNING)
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    logging.getLogger("s3transfer").setLevel(logging.WARNING)

    if args.cmd == "duplicates":
        run_duplicates(args)
    elif args.cmd == "db-init":
        conn = init_db(args.db)
        logging.info("Initialized database %s", args.db)
        conn.close()
    elif args.cmd == "db-list":
        list_db(args.db, args.bucket)
    elif args.cmd == "cleanup":
        run_cleanup(args)
    elif args.cmd == "db-deletions":
        list_deletions(args.db, args.bucket)
    elif args.cmd == "restore":
        run_restore(args)
    elif args.cmd == "report":
        report_stats(args.db, args.bucket)


if __name__ == "__main__":
    main()
