#!/usr/bin/env python3
"""Upload local files to S3 from an explicit manifest, safely and resumably.

Safety model:
- Every destination key is checked with HEAD before writing. Missing keys are
  uploaded; existing keys are only accepted as a "verified match" when size
  and SHA-256 agree, otherwise they are reported as conflicts and never
  overwritten.
- Writes use conditional requests (``IfNoneMatch='*'``) so a key created by
  someone else between HEAD and PUT is not overwritten.
- Uploads send SHA-256 checksums that S3 validates, and are verified again
  with HEAD afterwards. Only verified uploads are written to the journal.
- The resume journal is bound to the destination bucket and prefix; a journal
  from a different destination is refused rather than used for skipping.

Manifest format (JSON Lines), one object per line::

    {"path": "photos/a.jpg"}
    {"path": "photos/b.jpg", "key": "2024/b.jpg"}

``key`` is relative to ``--prefix``. When it is missing it is derived from
``path`` relative to ``--source-root``. Relative paths are resolved against
``--source-root`` when given, otherwise against the current directory.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import logging
import os
import stat
import sys
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

from botocore.exceptions import ClientError, NoCredentialsError, ProfileNotFound

from s3_duplicate_finder import CHUNK_SIZE, make_s3_client

MB = 1024 * 1024
JOURNAL_VERSION = 1
MIN_PART_SIZE = 5 * MB  # S3 minimum for every part except the last
MAX_PART_SIZE = 512 * MB  # S3 allows 5 GiB; capped because each worker holds one part in memory
MAX_PARTS = 10000
MAX_SINGLE_PUT = 5 * 1024 * MB

# Per-entry outcomes
UPLOAD = "upload"  # dry run: would upload
UPLOADED = "uploaded"
MATCH = "match"  # verified match, skipped
CONFLICT = "conflict"
JOURNAL_SKIP = "journal_skip"
ERROR = "error"

STATUS_LABELS = [
    (UPLOAD, "upload"),
    (UPLOADED, "uploaded"),
    (MATCH, "verified match"),
    (CONFLICT, "conflict"),
    (JOURNAL_SKIP, "journal skip"),
    (ERROR, "error"),
]


class ManifestError(Exception):
    """The manifest or destination arguments are invalid."""


class JournalError(Exception):
    """The journal cannot be used for this destination."""


class LocalFileChanged(Exception):
    """The local file changed while it was being read."""


class RunAborted(Exception):
    """A queued entry was not started because the run is stopping."""


# --- planning ----------------------------------------------------------------


@dataclass(frozen=True)
class ManifestEntry:
    path: str  # absolute local path
    key: str  # key relative to the prefix


@dataclass
class EntryResult:
    key: str  # full S3 key (prefix + relative key)
    path: str
    size: int
    status: str
    reason: str = ""


@dataclass
class Plan:
    entries: List[ManifestEntry] = field(default_factory=list)
    conflicts: List[EntryResult] = field(default_factory=list)


def validate_key(key, what: str = "key") -> str:
    """Return ``key`` if it is a safe relative S3 key, else raise ManifestError."""
    if not isinstance(key, str) or not key:
        raise ManifestError(f"{what} must be a non-empty string")
    if key.startswith("/") or key.startswith("\\"):
        raise ManifestError(f"{what} must be relative, got absolute {key!r}")
    for segment in key.split("/"):
        if segment == "..":
            raise ManifestError(f"{what} must not contain '..' segments: {key!r}")
        if segment in ("", "."):
            raise ManifestError(f"{what} must not contain empty or '.' segments: {key!r}")
    return key


def normalize_prefix(prefix: str) -> str:
    """Validate a destination prefix and make sure it ends with '/'."""
    if not prefix or not prefix.strip("/"):
        raise ManifestError("prefix must be non-empty")
    validate_key(prefix.rstrip("/"), what="prefix")
    return prefix.rstrip("/") + "/"


def _escapes(rel: str) -> bool:
    return rel == os.curdir or rel == os.pardir or rel.startswith(os.pardir + os.sep)


def load_manifest(manifest_path: str, source_root: str | None = None) -> List[ManifestEntry]:
    """Parse a JSON Lines manifest. Raises ManifestError listing every bad line."""
    root = os.path.abspath(source_root) if source_root else None
    real_root = os.path.realpath(source_root) if source_root else None
    entries: List[ManifestEntry] = []
    problems: List[str] = []
    with open(manifest_path, "r", encoding="utf-8") as fh:
        for lineno, line in enumerate(fh, start=1):
            if not line.strip():
                continue
            try:
                rec = json.loads(line)
                if not isinstance(rec, dict):
                    raise ManifestError("line must be a JSON object")
                path = rec.get("path")
                if not isinstance(path, str) or not path:
                    raise ManifestError("'path' must be a non-empty string")
                if os.path.isabs(path):
                    abs_path = os.path.normpath(path)
                else:
                    abs_path = os.path.normpath(os.path.join(root or os.getcwd(), path))
                if "key" in rec and rec["key"] is not None:
                    key = validate_key(rec["key"])
                else:
                    if root is None:
                        raise ManifestError("'key' is missing and --source-root was not given")
                    rel = os.path.relpath(abs_path, root)
                    if _escapes(rel):
                        raise ManifestError(f"path is outside --source-root: {path!r}")
                    # resolve symlinks too, so a link inside the root cannot
                    # pull in files from elsewhere
                    if _escapes(os.path.relpath(os.path.realpath(abs_path), real_root)):
                        raise ManifestError(f"path resolves outside --source-root (symlink): {path!r}")
                    key = validate_key(rel.replace(os.sep, "/"))
                entries.append(ManifestEntry(path=abs_path, key=key))
            except ValueError as exc:
                problems.append(f"line {lineno}: invalid JSON ({exc})")
            except ManifestError as exc:
                problems.append(f"line {lineno}: {exc}")
    if problems:
        raise ManifestError("invalid manifest:\n  " + "\n  ".join(problems))
    return entries


def build_plan(entries: List[ManifestEntry], prefix: str) -> Plan:
    """Dedupe identical entries and report keys claimed by different paths."""
    by_key: Dict[str, List[str]] = {}
    for e in entries:
        paths = by_key.setdefault(e.key, [])
        if e.path not in paths:
            paths.append(e.path)
    plan = Plan()
    for key, paths in by_key.items():
        if len(paths) == 1:
            plan.entries.append(ManifestEntry(path=paths[0], key=key))
            continue
        for path in paths:
            try:
                size = os.stat(path).st_size
            except OSError:
                size = 0
            plan.conflicts.append(
                EntryResult(prefix + key, path, size, CONFLICT,
                            f"manifest maps {len(paths)} different paths to this key")
            )
    return plan


# --- checksums ---------------------------------------------------------------


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


@dataclass
class LocalDigest:
    size: int
    sha256_hex: str
    sha256_b64: str
    part_b64: List[str]

    @property
    def composite(self) -> Optional[str]:
        """S3 multipart checksum: base64(sha256(concat(part digests))) + '-N'."""
        if not self.part_b64:
            return None
        joined = b"".join(base64.b64decode(p) for p in self.part_b64)
        return f"{_b64(hashlib.sha256(joined).digest())}-{len(self.part_b64)}"

    def expected_checksums(self) -> set:
        out = {self.sha256_b64}
        if self.composite:
            out.add(self.composite)
        return out


def compute_local_digest(path: str, part_size: int) -> LocalDigest:
    """Hash a file once, producing the full SHA-256 and per-part SHA-256s."""
    full = hashlib.sha256()
    part = hashlib.sha256()
    part_filled = 0
    size = 0
    parts: List[str] = []
    with open(path, "rb") as fh:
        while True:
            data = fh.read(min(CHUNK_SIZE, part_size - part_filled))
            if not data:
                break
            full.update(data)
            part.update(data)
            part_filled += len(data)
            size += len(data)
            if part_filled == part_size:
                parts.append(_b64(part.digest()))
                part = hashlib.sha256()
                part_filled = 0
    if part_filled:
        parts.append(_b64(part.digest()))
    digest = full.digest()
    return LocalDigest(size=size, sha256_hex=digest.hex(), sha256_b64=_b64(digest), part_b64=parts)


def classify_remote(head: dict, digest: LocalDigest) -> Tuple[bool, str]:
    """Return (is_verified_match, reason) for an existing object."""
    remote_size = head.get("ContentLength")
    if remote_size != digest.size:
        return False, f"size differs (remote {remote_size}, local {digest.size})"
    meta_sha = (head.get("Metadata") or {}).get("sha256")
    remote_checksum = head.get("ChecksumSHA256")
    if remote_checksum and _checksum_comparable(remote_checksum, digest):
        # S3 computed this checksum itself, so it decides; metadata is only
        # client-supplied and must not override a contradicting checksum.
        if remote_checksum in digest.expected_checksums():
            return True, "size and ChecksumSHA256 match"
        return False, "content differs (ChecksumSHA256 does not match)"
    if meta_sha and meta_sha.lower() == digest.sha256_hex:
        return True, "size and metadata sha256 match"
    if meta_sha:
        return False, "content differs (metadata sha256 does not match)"
    if remote_checksum:
        return False, "cannot verify: composite ChecksumSHA256 uses a different part count and no sha256 metadata"
    return False, "cannot verify: object has no sha256 metadata or ChecksumSHA256"


def _checksum_comparable(checksum: str, digest: LocalDigest) -> bool:
    """True if ``checksum`` is a full-object checksum or a composite with our part count."""
    base, sep, count = checksum.rpartition("-")
    if not sep:
        return True
    return count.isdigit() and int(count) == len(digest.part_b64)


def verify_uploaded(head: dict, digest: LocalDigest, expected_checksum: str) -> List[str]:
    """Return a list of verification problems for an object we just wrote."""
    problems = []
    if head.get("ContentLength") != digest.size:
        problems.append(f"size {head.get('ContentLength')} != {digest.size}")
    if head.get("ChecksumSHA256") != expected_checksum:
        problems.append(f"ChecksumSHA256 {head.get('ChecksumSHA256')!r} != {expected_checksum!r}")
    meta_sha = (head.get("Metadata") or {}).get("sha256")
    if meta_sha != digest.sha256_hex:
        problems.append(f"metadata sha256 {meta_sha!r} != {digest.sha256_hex!r}")
    return problems


# --- journal -----------------------------------------------------------------


class Journal:
    """Append-only JSON Lines journal bound to one bucket + prefix."""

    def __init__(self, path: str, bucket: str, prefix: str):
        self.path = path
        self.bucket = bucket
        self.prefix = prefix
        self.entries: Dict[str, dict] = {}
        self._fh = None
        self._lock = threading.Lock()

    def load(self) -> "Journal":
        """Read existing entries. Raises JournalError on a binding mismatch."""
        if not os.path.exists(self.path) or os.path.getsize(self.path) == 0:
            return self
        with open(self.path, "rb") as fh:
            first = fh.readline()
            try:
                header = json.loads(first)
            except ValueError:
                raise JournalError(f"journal {self.path} has an unreadable header; refusing to use it")
            if not isinstance(header, dict) or header.get("type") != "header":
                raise JournalError(f"journal {self.path} does not start with a header; refusing to use it")
            if header.get("version") != JOURNAL_VERSION:
                raise JournalError(f"journal {self.path} has unsupported version {header.get('version')!r}")
            if header.get("bucket") != self.bucket or header.get("prefix") != self.prefix:
                raise JournalError(
                    f"journal {self.path} belongs to s3://{header.get('bucket')}/{header.get('prefix')}, "
                    f"not s3://{self.bucket}/{self.prefix}; use a separate journal for each destination"
                )
            for lineno, line in enumerate(fh, start=2):
                if not line.strip():
                    continue
                try:
                    rec = json.loads(line)
                except ValueError:
                    # most likely a final line cut short by an interrupted write
                    logging.warning("Ignoring unreadable journal line %d in %s", lineno, self.path)
                    continue
                if isinstance(rec, dict) and rec.get("type") == "entry" and isinstance(rec.get("key"), str):
                    self.entries[rec["key"]] = rec
                else:
                    logging.warning("Ignoring unexpected journal line %d in %s", lineno, self.path)
        logging.info("Loaded %d journal entries from %s", len(self.entries), self.path)
        return self

    def can_skip(self, key: str, path: str, st: os.stat_result) -> bool:
        rec = self.entries.get(key)
        return (
            rec is not None
            and rec.get("key") == key
            and rec.get("path") == path
            and rec.get("size") == st.st_size
            and rec.get("mtime_ns") == st.st_mtime_ns
        )

    def open_for_append(self) -> None:
        parent = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(parent, exist_ok=True)
        is_new = not os.path.exists(self.path) or os.path.getsize(self.path) == 0
        if not is_new:
            with open(self.path, "rb") as fh:
                fh.seek(-1, os.SEEK_END)
                needs_newline = fh.read(1) != b"\n"
        self._fh = open(self.path, "ab")
        if is_new:
            header = {"type": "header", "version": JOURNAL_VERSION, "bucket": self.bucket, "prefix": self.prefix}
            self._write_line(header)
        elif needs_newline:
            # terminate a truncated last line so the next entry starts cleanly
            self._fh.write(b"\n")
            self._sync()

    def append(self, record: dict) -> None:
        with self._lock:
            self._write_line(record)
            self.entries[record["key"]] = record

    def close(self) -> None:
        if self._fh:
            self._fh.close()
            self._fh = None

    def _write_line(self, record: dict) -> None:
        self._fh.write((json.dumps(record, sort_keys=True) + "\n").encode("utf-8"))
        self._sync()

    def _sync(self) -> None:
        self._fh.flush()
        os.fsync(self._fh.fileno())


# --- S3 operations -----------------------------------------------------------


def _error_code(exc: ClientError) -> str:
    return str(exc.response.get("Error", {}).get("Code", ""))


def _http_status(exc: ClientError) -> Optional[int]:
    return exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")


def _is_not_found(exc: ClientError) -> bool:
    return _error_code(exc) in ("404", "NoSuchKey", "NotFound") or _http_status(exc) == 404


def _is_precondition_failed(exc: ClientError) -> bool:
    return _error_code(exc) in ("PreconditionFailed", "412") or _http_status(exc) == 412


def head_or_none(s3, bucket: str, key: str) -> Optional[dict]:
    try:
        return s3.head_object(Bucket=bucket, Key=key, ChecksumMode="ENABLED")
    except ClientError as exc:
        if _is_not_found(exc):
            return None
        raise


@dataclass
class BackupConfig:
    bucket: str
    prefix: str  # normalized, ends with '/'
    journal_path: str
    concurrency: int = 4
    multipart_threshold: int = 64 * MB
    part_size: int = 16 * MB
    dry_run: bool = False


@dataclass
class BackupReport:
    results: List[EntryResult]
    dry_run: bool

    def by_status(self, status: str) -> List[EntryResult]:
        return [r for r in self.results if r.status == status]

    @property
    def exit_code(self) -> int:
        return 1 if self.by_status(CONFLICT) or self.by_status(ERROR) else 0


class BackupRunner:
    def __init__(self, s3, config: BackupConfig, journal: Journal):
        self.s3 = s3
        self.cfg = config
        self.journal = journal
        # Set on any fatal error (worker or main thread, e.g. Ctrl-C) so queued
        # entries do not start and in-flight multipart uploads stop between parts.
        self.stop_event = threading.Event()

    def process(self, entry: ManifestEntry) -> EntryResult:
        # After a fatal error (e.g. KeyboardInterrupt) in any worker, queued
        # entries must not start uploading.
        if self.stop_event.is_set():
            raise RunAborted("run aborted")
        try:
            return self._process(entry)
        except BaseException:
            self.stop_event.set()
            raise

    def _process(self, entry: ManifestEntry) -> EntryResult:
        key = self.cfg.prefix + entry.key
        try:
            st = os.stat(entry.path)
        except OSError as exc:
            return EntryResult(key, entry.path, 0, ERROR, f"cannot read local file: {exc.strerror}")
        if not stat.S_ISREG(st.st_mode):
            return EntryResult(key, entry.path, 0, ERROR, "local path is not a regular file")
        if self.journal.can_skip(key, entry.path, st):
            return EntryResult(key, entry.path, st.st_size, JOURNAL_SKIP, "unchanged since journaled upload")
        try:
            remote = head_or_none(self.s3, self.cfg.bucket, key)
            if remote is None:
                if self.cfg.dry_run:
                    return EntryResult(key, entry.path, st.st_size, UPLOAD, "not in S3")
                return self._upload(entry, key, st)
            digest = compute_local_digest(entry.path, self.cfg.part_size)
            ok, reason = classify_remote(remote, digest)
            return EntryResult(key, entry.path, digest.size, MATCH if ok else CONFLICT, reason)
        except RunAborted:
            raise
        except Exception as exc:  # report per file and keep going
            logging.debug("Failure processing %s", key, exc_info=True)
            return EntryResult(key, entry.path, st.st_size, ERROR, f"{type(exc).__name__}: {exc}")

    def _upload(self, entry: ManifestEntry, key: str, st: os.stat_result) -> EntryResult:
        digest = compute_local_digest(entry.path, self.cfg.part_size)
        if digest.size != st.st_size:
            raise LocalFileChanged("file size changed while hashing")
        multipart = digest.size >= self.cfg.multipart_threshold
        if multipart and len(digest.part_b64) > MAX_PARTS:
            return EntryResult(key, entry.path, digest.size, ERROR,
                               f"needs {len(digest.part_b64)} parts (max {MAX_PARTS}); increase --part-size-mb")
        expected = digest.composite if multipart else digest.sha256_b64
        logging.info("Uploading %s (%d bytes%s)", key, digest.size,
                     f", {len(digest.part_b64)} parts" if multipart else "")
        try:
            if multipart:
                self._put_multipart(entry.path, key, digest)
            else:
                self._put_single(entry.path, key, digest)
        except ClientError as exc:
            if not _is_precondition_failed(exc):
                raise
            # someone created the key after our HEAD; never retry unconditionally
            logging.warning("%s was created by another writer during upload; re-checking", key)
            remote = head_or_none(self.s3, self.cfg.bucket, key)
            if remote is None:
                return EntryResult(key, entry.path, digest.size, ERROR, "precondition failed but object not found")
            ok, reason = classify_remote(remote, digest)
            return EntryResult(key, entry.path, digest.size, MATCH if ok else CONFLICT,
                               f"created concurrently; {reason}")

        remote = head_or_none(self.s3, self.cfg.bucket, key)
        if remote is None:
            return EntryResult(key, entry.path, digest.size, ERROR, "verification failed: object not found after upload")
        problems = verify_uploaded(remote, digest, expected)
        if problems:
            return EntryResult(key, entry.path, digest.size, ERROR, "verification failed: " + "; ".join(problems))
        st_after = os.stat(entry.path)
        if (st_after.st_size, st_after.st_mtime_ns) != (st.st_size, st.st_mtime_ns):
            return EntryResult(key, entry.path, digest.size, ERROR,
                               "local file changed during upload; not journaled")
        self.journal.append({
            "type": "entry",
            "key": key,
            "path": entry.path,
            "size": digest.size,
            "mtime_ns": st.st_mtime_ns,
            "sha256": digest.sha256_hex,
            "s3_checksum_sha256": remote.get("ChecksumSHA256"),
            "multipart": multipart,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })
        return EntryResult(key, entry.path, digest.size, UPLOADED, "uploaded and verified")

    def _put_single(self, path: str, key: str, digest: LocalDigest) -> None:
        with open(path, "rb") as body:
            self.s3.put_object(
                Bucket=self.cfg.bucket,
                Key=key,
                Body=body,
                ChecksumAlgorithm="SHA256",
                ChecksumSHA256=digest.sha256_b64,
                IfNoneMatch="*",
                Metadata={"sha256": digest.sha256_hex},
            )

    def _put_multipart(self, path: str, key: str, digest: LocalDigest) -> None:
        # ChecksumType='COMPOSITE' makes S3 report ChecksumSHA256 as
        # base64(sha256(concat(part digests)))-N, which LocalDigest.composite
        # reproduces. Confirm this '-N' format once against a private test
        # bucket before relying on it for large backups.
        resp = self.s3.create_multipart_upload(
            Bucket=self.cfg.bucket,
            Key=key,
            ChecksumAlgorithm="SHA256",
            ChecksumType="COMPOSITE",
            Metadata={"sha256": digest.sha256_hex},
        )
        upload_id = resp["UploadId"]
        try:
            parts = []
            with open(path, "rb") as fh:
                for number, expected_part in enumerate(digest.part_b64, start=1):
                    self._check_stop(key)
                    data = fh.read(self.cfg.part_size)
                    part_checksum = _b64(hashlib.sha256(data).digest())
                    if part_checksum != expected_part:
                        raise LocalFileChanged(f"part {number} changed since hashing")
                    r = self.s3.upload_part(
                        Bucket=self.cfg.bucket,
                        Key=key,
                        UploadId=upload_id,
                        PartNumber=number,
                        Body=data,
                        ChecksumSHA256=part_checksum,
                    )
                    parts.append({"PartNumber": number, "ETag": r["ETag"],
                                  "ChecksumSHA256": r.get("ChecksumSHA256", part_checksum)})
                if fh.read(1):
                    raise LocalFileChanged("file grew since hashing")
            self._check_stop(key)
            self.s3.complete_multipart_upload(
                Bucket=self.cfg.bucket,
                Key=key,
                UploadId=upload_id,
                MultipartUpload={"Parts": parts},
                IfNoneMatch="*",
            )
        except BaseException:
            self._abort_multipart(key, upload_id)
            raise

    def _check_stop(self, key: str) -> None:
        if self.stop_event.is_set():
            logging.warning("Stopping multipart upload of %s because the run is stopping", key)
            raise RunAborted("run aborted")

    def _abort_multipart(self, key: str, upload_id: str) -> None:
        try:
            self.s3.abort_multipart_upload(Bucket=self.cfg.bucket, Key=key, UploadId=upload_id)
            logging.info("Aborted multipart upload for %s", key)
        except ClientError as exc:
            if _error_code(exc) == "NoSuchUpload":
                # complete_multipart_upload may have succeeded server-side even
                # though the client saw an error; the next run re-checks the key.
                logging.warning("Multipart upload for %s had already completed or no longer exists; "
                                "nothing to abort", key)
            else:
                logging.error("Could not abort multipart upload for %s; abort it manually", key, exc_info=True)
        except Exception:
            logging.error("Could not abort multipart upload for %s; abort it manually", key, exc_info=True)


def run_backup(s3, config: BackupConfig, plan: Plan) -> BackupReport:
    """Classify and (unless dry run) upload every planned entry.

    The journal is loaded and its binding checked before any S3 call, so a
    mismatched journal raises JournalError without touching S3.
    """
    journal = Journal(config.journal_path, config.bucket, config.prefix).load()
    results: List[EntryResult] = list(plan.conflicts)
    if not config.dry_run:
        journal.open_for_append()
    runner = BackupRunner(s3, config, journal)
    ex = ThreadPoolExecutor(max_workers=config.concurrency)
    try:
        futures = [ex.submit(runner.process, e) for e in plan.entries]
        for fut in as_completed(futures):
            if isinstance(fut.exception(), RunAborted):
                continue  # the fatal error from another worker is raised instead
            r = fut.result()
            log = logging.warning if r.status in (CONFLICT, ERROR) else logging.info
            log("%s: %s (%s)", r.status, r.key, r.reason)
            results.append(r)
    except BaseException:
        runner.stop_event.set()  # e.g. Ctrl-C: in-flight multipart uploads stop and abort
        ex.shutdown(wait=True, cancel_futures=True)
        raise
    finally:
        ex.shutdown(wait=True)
        journal.close()
    results.sort(key=lambda r: (r.key, r.path))
    return BackupReport(results=results, dry_run=config.dry_run)


def format_report(report: BackupReport, config: BackupConfig) -> str:
    title = "Dry run plan" if report.dry_run else "Backup summary"
    lines = [f"{title} for s3://{config.bucket}/{config.prefix}"]
    for status, label in STATUS_LABELS:
        if report.dry_run and status == UPLOADED:
            continue
        if not report.dry_run and status == UPLOAD:
            continue
        items = report.by_status(status)
        lines.append(f"  {label + ':':16} {len(items):6d} files {sum(r.size for r in items):15d} bytes")
    for status, heading in ((CONFLICT, "Conflicts"), (ERROR, "Errors")):
        items = report.by_status(status)
        if items:
            lines.append(f"{heading}:")
            lines.extend(f"  {r.key} <- {r.path}: {r.reason}" for r in items)
    return "\n".join(lines)


# --- CLI ---------------------------------------------------------------------


def _positive_int(value: str) -> int:
    n = int(value)
    if n < 1:
        raise argparse.ArgumentTypeError("must be >= 1")
    return n


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Upload files listed in a manifest to S3 without overwriting anything")
    p.add_argument("--manifest", required=True,
                   help='JSON Lines file; each line {"path": ..., "key": optional key relative to --prefix}')
    p.add_argument("--source-root", default=None,
                   help="Directory used to derive keys for entries without 'key' (required for those entries)")
    p.add_argument("--profile", required=True, help="AWS profile name")
    p.add_argument("--bucket", required=True, help="Destination bucket")
    p.add_argument("--prefix", required=True, help="Destination key prefix (non-empty; '/' is appended if missing)")
    p.add_argument("--journal", required=True,
                   help="Resume journal path, bound to bucket+prefix (e.g. .local/backup-journal.jsonl; .local/ is gitignored)")
    p.add_argument("--region", default=None, help="AWS region")
    p.add_argument("--concurrency", type=_positive_int, default=4, help="Files processed in parallel (default 4)")
    p.add_argument("--multipart-threshold-mb", type=_positive_int, default=64,
                   help="Use multipart upload for files at least this size (MiB, default 64, max 5120)")
    p.add_argument("--part-size-mb", type=_positive_int, default=16,
                   help="Multipart part size (MiB, default 16, min 5, max 512). Each worker holds one "
                        "part in memory, so peak memory is about concurrency x part size")
    p.add_argument("--dry-run", action="store_true", help="Only HEAD objects and print the plan; write nothing")
    p.add_argument("--verbose", "-v", action="store_true", help="Debug logging")
    return p


def main(argv: List[str] | None = None) -> int:
    p = build_parser()
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(levelname)s: %(message)s")

    part_size = args.part_size_mb * MB
    threshold = args.multipart_threshold_mb * MB
    if not MIN_PART_SIZE <= part_size <= MAX_PART_SIZE:
        p.error("--part-size-mb must be between 5 and 512")
    if threshold > MAX_SINGLE_PUT:
        p.error("--multipart-threshold-mb must be at most 5120")
    if not args.bucket.strip():
        p.error("--bucket must be non-empty")
    if not args.profile.strip():
        # an empty profile would let make_s3_client fall back to .env/AWS_PROFILE
        p.error("--profile must be non-empty")

    try:
        prefix = normalize_prefix(args.prefix)
        plan = build_plan(load_manifest(args.manifest, args.source_root), prefix)
    except (ManifestError, OSError) as exc:
        logging.error("%s", exc)
        return 2

    config = BackupConfig(
        bucket=args.bucket,
        prefix=prefix,
        journal_path=args.journal,
        concurrency=args.concurrency,
        multipart_threshold=threshold,
        part_size=part_size,
        dry_run=args.dry_run,
    )
    try:
        s3 = make_s3_client(args.profile, args.region)
    except (ProfileNotFound, NoCredentialsError, OSError) as exc:
        logging.error("Cannot create S3 client for profile %r: %s", args.profile, exc)
        return 2
    try:
        report = run_backup(s3, config, plan)
    except JournalError as exc:
        logging.error("%s", exc)
        return 2
    print(format_report(report, config))
    return report.exit_code


if __name__ == "__main__":
    sys.exit(main())
