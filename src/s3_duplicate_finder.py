#!/usr/bin/env python3
"""Find duplicate objects in S3 buckets.

Strategy:
- List objects and gather size + ETag
- Group by size; for groups >1, try to use ETag when reliable
- For remaining ambiguous groups, compute a sample-based hash (head+tail)
- For groups still ambiguous, compute full SHA256 by streaming

Reads AWS profile/region from a local .env file when available.

Note:
The `max_kb`/`min_kb` filters used by the CLI and helper functions are
expressed in **kilobytes**.  A value of `1024` corresponds to a 1 MB file.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Tuple

from dotenv import load_dotenv
try:
    from tqdm import tqdm
except Exception:
    tqdm = None
import boto3
from botocore.config import Config

load_dotenv()

CHUNK_SIZE = 8 * 1024 * 1024

# number of bytes to sample from head/tail when doing a partial hash.
# arbitrary constant; previously was exposed via CLI but now fixed.
DEFAULT_SAMPLE_BYTES = 4096


def now_ms():
    return int(time.time() * 1000)


def read_price_env():
    # prices are configurable via env; defaults are approximate and may be inaccurate for your region
    p_get_1000 = float(os.getenv("PRICE_PER_1000_GET", os.getenv("AWS_S3_PRICE_PER_1000_GET", "0.40")))
    p_list_1000 = float(os.getenv("PRICE_PER_1000_LIST", os.getenv("AWS_S3_PRICE_PER_1000_LIST", "0.40")))
    p_gb = float(os.getenv("PRICE_PER_GB", os.getenv("AWS_S3_PRICE_PER_GB", "0.09")))
    return p_get_1000, p_list_1000, p_gb


def make_s3_client(profile: str | None, region: str | None):
    # prefer explicit args, fall back to .env values
    profile = profile or os.getenv("AWS_PROFILE") or os.getenv("AWS_DEFAULT_PROFILE")
    region = region or os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")
    # allow configuring timeouts via .env: S3_CONNECT_TIMEOUT, S3_READ_TIMEOUT (seconds)
    try:
        connect_timeout = int(os.getenv("S3_CONNECT_TIMEOUT", os.getenv("AWS_S3_CONNECT_TIMEOUT", "10")))
    except Exception:
        connect_timeout = 10
    try:
        read_timeout = int(os.getenv("S3_READ_TIMEOUT", os.getenv("AWS_S3_READ_TIMEOUT", "120")))
    except Exception:
        read_timeout = 120

    session = boto3.Session(profile_name=profile) if profile else boto3.Session()
    cfg = Config(region_name=region, connect_timeout=connect_timeout, read_timeout=read_timeout)
    logging.debug("Creating S3 client profile=%s region=%s connect_timeout=%s read_timeout=%s", profile, region, connect_timeout, read_timeout)
    return session.client("s3", config=cfg)


def list_objects(
    s3,
    bucket: str,
    prefix: str | None = None,
    stats: dict | None = None,
    # renamed to KB for clarity – callers should pass kilobytes (e.g. 1024=1 MB).
    max_kb: int | None = None,
    min_kb: int | None = None,
):
    paginator = s3.get_paginator("list_objects_v2")
    kwargs = {"Bucket": bucket}
    if prefix:
        kwargs["Prefix"] = prefix
    page_idx = 0
    try:
        for page in paginator.paginate(**kwargs):
            page_idx += 1
            if stats is not None:
                stats.setdefault("list_calls", 0)
                stats["list_calls"] += 1
            contents = page.get("Contents", [])
            logging.debug("Listed page %d for bucket %s, returned %d objects", page_idx, bucket, len(contents))
            if page_idx % 5 == 0 or page_idx == 1:
                total_so_far = stats.get("listed_objects", 0) if stats else 0
                logging.info("  listing %s — page %d, %d objects so far", bucket, page_idx, total_so_far)
            for obj in contents:
                size = obj["Size"]
                # threshold values are interpreted in kilobytes (KB) rather than
                # megabytes.  multiply by 1024 to convert to bytes.
                if max_kb is not None and size > max_kb * 1024:
                    if stats is not None:
                        stats.setdefault("skipped_large_objects", 0)
                        stats["skipped_large_objects"] += 1
                    continue
                if min_kb is not None and size < min_kb * 1024:
                    if stats is not None:
                        stats.setdefault("skipped_small_objects", 0)
                        stats["skipped_small_objects"] += 1
                    continue

                if stats is not None:
                    stats.setdefault("listed_objects", 0)
                    stats["listed_objects"] += 1
                yield {"Key": obj["Key"], "Size": size, "ETag": obj.get("ETag")}
    except Exception:
        logging.exception("Error while listing objects for bucket %s (page %d)", bucket, page_idx)
        raise


def is_etag_md5(etag: str | None) -> bool:
    if not etag:
        return False
    e = etag.strip('"')
    return "-" not in e


def sample_hash(s3, bucket: str, key: str, size: int, sample_bytes: int, stats: dict | None = None) -> str:
    m = hashlib.sha256()
    if sample_bytes <= 0:
        return ""
    # head
    try:
        logging.debug("Sampling head for %s/%s (size=%s)", bucket, key, size)
        head_range = f"bytes=0-{min(sample_bytes, size)-1}"
        resp = s3.get_object(Bucket=bucket, Key=key, Range=head_range)
        data = resp["Body"].read()
        m.update(data)
        if stats is not None:
            stats.setdefault("get_calls", 0)
            stats.setdefault("bytes_read", 0)
            stats["get_calls"] += 1
            stats["bytes_read"] += len(data)
    except Exception:
        logging.debug("Failed sampling head for %s/%s", bucket, key, exc_info=True)
        pass
    # tail
    if size > sample_bytes:
        try:
            start = max(0, size - sample_bytes)
            tail_range = f"bytes={start}-{size-1}"
            logging.debug("Sampling tail for %s/%s range=%s", bucket, key, tail_range)
            resp = s3.get_object(Bucket=bucket, Key=key, Range=tail_range)
            data = resp["Body"].read()
            m.update(data)
            if stats is not None:
                stats.setdefault("get_calls", 0)
                stats.setdefault("bytes_read", 0)
                stats["get_calls"] += 1
                stats["bytes_read"] += len(data)
        except Exception:
            logging.debug("Failed sampling tail for %s/%s", bucket, key, exc_info=True)
            pass
    return m.hexdigest()


LARGE_FILE_THRESHOLD = int(os.getenv("S3_LARGE_FILE_MB", "5")) * 1024 * 1024


def full_hash(s3, bucket: str, key: str, stats: dict | None = None, size: int | None = None) -> str:
    m = hashlib.sha256()
    resp = s3.get_object(Bucket=bucket, Key=key)
    stream = resp["Body"]
    if stats is not None:
        stats.setdefault("get_calls", 0)
        stats.setdefault("bytes_read", 0)
        stats["get_calls"] += 1
    bytes_hashed = 0
    show_progress = size and size >= LARGE_FILE_THRESHOLD
    if show_progress:
        logging.info("  hashing large file %s (%.1f MB)...", key, size / 1e6)
    while True:
        chunk = stream.read(CHUNK_SIZE)
        if not chunk:
            break
        m.update(chunk)
        bytes_hashed += len(chunk)
        if stats is not None:
            stats["bytes_read"] += len(chunk)
        if show_progress and bytes_hashed % (50 * 1024 * 1024) < CHUNK_SIZE:
            logging.info("  hashing %s — %d/%d MB (%.0f%%)",
                         key, bytes_hashed // (1024*1024), size // (1024*1024),
                         100 * bytes_hashed / size)
    if show_progress:
        logging.info("  hashing %s — done", key)
    return m.hexdigest()


def find_duplicates_for_bucket(
    s3,
    bucket: str,
    prefix: str | None,
    concurrency: int,
    stats: dict | None = None,
    dry_run: bool = False,
    max_kb: int | None = None,
    min_kb: int | None = None,
):
    objs = list(list_objects(s3, bucket, prefix, stats=stats, max_kb=max_kb, min_kb=min_kb))
    # group by size
    by_size: Dict[int, List[dict]] = {}
    for o in objs:
        by_size.setdefault(o["Size"], []).append(o)

    duplicate_groups: List[List[str]] = []

    # First pass: use size+ETag where ETag is MD5-like
    ambiguous_groups: List[List[dict]] = []
    for size, group in by_size.items():
        if len(group) == 1:
            continue
        # map etag when available and simple
        etag_map: Dict[str, List[dict]] = {}
        for o in group:
            etag = o.get("ETag")
            if is_etag_md5(etag):
                etag_map.setdefault(etag.strip('"'), []).append(o)
            else:
                etag_map.setdefault(None, []).append(o)

        # groups where etag provided and multiple share same etag -> duplicates
        for k, g in etag_map.items():
            if k is not None and len(g) > 1:
                duplicate_groups.append([{"key": o["Key"], "size": o["Size"]} for o in g])
            elif len(g) > 1:
                ambiguous_groups.append(g)

    # If dry-run is requested, skip GET/sample/full hashing and return ambiguous groups separately
    if dry_run:
        ambiguous_key_groups = [[{"key": o["Key"], "size": o["Size"]} for o in g] for g in ambiguous_groups]
        return {"duplicates": duplicate_groups, "ambiguous": ambiguous_key_groups}

    # For ambiguous groups, compute sample hash
    sample_map: Dict[str, List[dict]] = {}
    with ThreadPoolExecutor(max_workers=concurrency) as ex:
        futures = {}
        iterable = [(o["Key"], o["Size"]) for g in ambiguous_groups for o in g]
        total_samples = len(iterable)
        if tqdm and total_samples:
            pbar = tqdm(total=total_samples, desc=f"Sampling {bucket}")
        else:
            pbar = None
        for g in ambiguous_groups:
            for o in g:
                futures[ex.submit(sample_hash, s3, bucket, o["Key"], o["Size"], DEFAULT_SAMPLE_BYTES, stats)] = o
        for fut in as_completed(futures):
            o = futures[fut]
            h = fut.result()
            sample_map.setdefault(h, []).append(o)
            if pbar:
                pbar.update(1)
        if pbar:
            pbar.close()

    further_ambiguous: List[List[dict]] = []
    for h, g in sample_map.items():
        if len(g) > 1:
            further_ambiguous.append(g)

    # For further ambiguous, compute full hash
    with ThreadPoolExecutor(max_workers=concurrency) as ex:
        futures = {}
        iterable = [(o["Key"], o["Size"]) for g in further_ambiguous for o in g]
        total_full = len(iterable)
        if tqdm and total_full:
            pbar2 = tqdm(total=total_full, desc=f"Hashing full {bucket}")
        else:
            pbar2 = None
        for g in further_ambiguous:
            for o in g:
                futures[ex.submit(full_hash, s3, bucket, o["Key"], stats, o["Size"])] = o
        full_map: Dict[str, List[dict]] = {}
        for fut in as_completed(futures):
            o = futures[fut]
            h = fut.result()
            full_map.setdefault(h, []).append(o)
            if pbar2:
                pbar2.update(1)
        if pbar2:
            pbar2.close()

    for h, g in full_map.items():
        if len(g) > 1:
            duplicate_groups.append([{"key": o["Key"], "size": o["Size"]} for o in g])

    return {"duplicates": duplicate_groups, "ambiguous": []}


def main():
    p = argparse.ArgumentParser(description="Find duplicate objects in S3 buckets")
    p.add_argument("--buckets", "-b", nargs="+", help="Buckets to scan; if omitted scans all buckets", default=None)
    p.add_argument("--prefix", help="Only scan keys with this prefix", default=None)
    p.add_argument("--profile", help="AWS profile name (overrides .env)", default=None)
    p.add_argument("--region", help="AWS region for client (overrides .env)", default=None)
    p.add_argument("--concurrency", type=int, default=8)
    # thresholds are specified in kilobytes (KB)
    p.add_argument(
        "--max-kb",
        type=int,
        default=None,
        help="Skip files larger than this threshold (kilobytes; 1024 = 1 MB).",
    )
    p.add_argument(
        "--min-kb",
        type=int,
        default=None,
        help="Skip files smaller than this threshold (kilobytes; 1024 = 1 MB).",
    )
    args = p.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")

    s3 = make_s3_client(args.profile, args.region)

    buckets = args.buckets
    if not buckets:
        resp = s3.list_buckets()
        buckets = [b["Name"] for b in resp.get("Buckets", [])]

    result = {}
    for bucket in buckets:
        logging.info("Scanning bucket %s", bucket)
        groups = find_duplicates_for_bucket(
            s3,
            bucket,
            args.prefix,
            args.concurrency,
            max_kb=args.max_kb,
            min_kb=args.min_kb,
        )
        if groups:
            result[bucket] = [[item["key"] for item in grp] for grp in groups.get("duplicates", [])]

    # emit results to stdout as JSON; consuming tools (e.g. a DB helper)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
