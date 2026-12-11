import base64
import hashlib
import json
import os
import threading

import pytest
from botocore.exceptions import ClientError

import s3_backup
from s3_backup import (
    CONFLICT,
    ERROR,
    JOURNAL_SKIP,
    MATCH,
    UPLOAD,
    UPLOADED,
    BackupConfig,
    JournalError,
    ManifestError,
    build_plan,
    format_report,
    load_manifest,
    normalize_prefix,
    run_backup,
)

BUCKET = "example-bucket"
PREFIX = "backups/"


def b64sha(data: bytes) -> str:
    return base64.b64encode(hashlib.sha256(data).digest()).decode("ascii")


def client_error(code, status, op):
    return ClientError({"Error": {"Code": code, "Message": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, op)


class Crash(BaseException):
    """Simulates the process dying (not caught as a per-file error)."""


class FakeS3:
    """In-memory S3 subset with conditional writes and SHA-256 checksums.

    ``hook(fake, op, params)`` runs before every call and may raise or mutate
    state (failure injection, simulated concurrent writers).
    ``checksum_override[key]`` replaces the stored checksum to simulate a
    server-side mismatch.
    ``fail_after_success`` is a set of op names that complete server-side and
    then raise a client error, like a response lost on the network.
    """

    WRITE_OPS = {"put_object", "create_multipart_upload", "upload_part",
                 "complete_multipart_upload", "abort_multipart_upload"}

    def __init__(self, hook=None):
        self.objects = {}  # (bucket, key) -> {"data", "metadata", "checksum"}
        self.uploads = {}  # upload_id -> {"bucket", "key", "metadata", "parts"}
        self.calls = []
        self.hook = hook
        self.checksum_override = {}
        self.fail_after_success = set()
        self._lock = threading.Lock()
        self._next_upload = 0

    def _lost_response(self, op):
        if op in self.fail_after_success:
            raise client_error("InternalError", 500, op)

    def _call(self, op, params):
        with self._lock:
            self.calls.append((op, dict(params)))
        if self.hook:
            self.hook(self, op, params)

    def ops(self, name=None):
        return [(op, p) for op, p in self.calls if name is None or op == name]

    @property
    def write_calls(self):
        return [c for c in self.calls if c[0] in self.WRITE_OPS]

    def store(self, bucket, key, data, metadata=None, checksum=None):
        self.objects[(bucket, key)] = {"data": data, "metadata": dict(metadata or {}), "checksum": checksum}

    def head_object(self, Bucket, Key, ChecksumMode=None):
        self._call("head_object", {"Bucket": Bucket, "Key": Key, "ChecksumMode": ChecksumMode})
        obj = self.objects.get((Bucket, Key))
        if obj is None:
            raise client_error("404", 404, "HeadObject")
        resp = {"ContentLength": len(obj["data"]), "ETag": '"%s"' % hashlib.md5(obj["data"]).hexdigest(),
                "Metadata": {k.lower(): v for k, v in obj["metadata"].items()}}  # S3 lowercases user metadata keys
        if ChecksumMode == "ENABLED" and obj["checksum"]:
            resp["ChecksumSHA256"] = obj["checksum"]
        return resp

    def put_object(self, Bucket, Key, Body, ChecksumAlgorithm=None, ChecksumSHA256=None,
                   IfNoneMatch=None, Metadata=None):
        self._call("put_object", {"Bucket": Bucket, "Key": Key, "ChecksumAlgorithm": ChecksumAlgorithm,
                                  "ChecksumSHA256": ChecksumSHA256, "IfNoneMatch": IfNoneMatch,
                                  "Metadata": Metadata})
        data = Body.read() if hasattr(Body, "read") else Body
        actual = b64sha(data)
        if ChecksumSHA256 is not None and ChecksumSHA256 != actual:
            raise client_error("BadDigest", 400, "PutObject")
        with self._lock:
            if IfNoneMatch == "*" and (Bucket, Key) in self.objects:
                raise client_error("PreconditionFailed", 412, "PutObject")
            checksum = actual if (ChecksumAlgorithm or ChecksumSHA256) else None
            self.store(Bucket, Key, data, Metadata, self.checksum_override.get(Key, checksum))
        self._lost_response("put_object")
        return {"ETag": '"%s"' % hashlib.md5(data).hexdigest(), "ChecksumSHA256": actual}

    def create_multipart_upload(self, Bucket, Key, ChecksumAlgorithm=None, ChecksumType=None, Metadata=None):
        self._call("create_multipart_upload", {"Bucket": Bucket, "Key": Key, "ChecksumAlgorithm": ChecksumAlgorithm,
                                               "ChecksumType": ChecksumType, "Metadata": Metadata})
        if ChecksumType not in (None, "COMPOSITE"):
            raise client_error("InvalidRequest", 400, "CreateMultipartUpload")  # SHA256 is composite-only
        with self._lock:
            self._next_upload += 1
            upload_id = f"upload-{self._next_upload}"
            self.uploads[upload_id] = {"bucket": Bucket, "key": Key, "metadata": dict(Metadata or {}),
                                       "algorithm": ChecksumAlgorithm, "parts": {}}
        return {"UploadId": upload_id}

    def upload_part(self, Bucket, Key, UploadId, PartNumber, Body, ChecksumSHA256=None):
        self._call("upload_part", {"Bucket": Bucket, "Key": Key, "UploadId": UploadId,
                                   "PartNumber": PartNumber, "ChecksumSHA256": ChecksumSHA256})
        upload = self.uploads.get(UploadId)
        if upload is None or (upload["bucket"], upload["key"]) != (Bucket, Key):
            raise client_error("NoSuchUpload", 404, "UploadPart")
        if upload["algorithm"] and ChecksumSHA256 is None:
            raise client_error("InvalidRequest", 400, "UploadPart")
        data = Body.read() if hasattr(Body, "read") else Body
        actual = b64sha(data)
        if ChecksumSHA256 is not None and ChecksumSHA256 != actual:
            raise client_error("BadDigest", 400, "UploadPart")
        etag = '"%s"' % hashlib.md5(data).hexdigest()
        self.uploads[UploadId]["parts"][PartNumber] = {"data": data, "checksum": actual, "etag": etag}
        return {"ETag": etag, "ChecksumSHA256": actual}

    def complete_multipart_upload(self, Bucket, Key, UploadId, MultipartUpload, IfNoneMatch=None):
        self._call("complete_multipart_upload", {"Bucket": Bucket, "Key": Key, "UploadId": UploadId,
                                                 "MultipartUpload": MultipartUpload, "IfNoneMatch": IfNoneMatch})
        upload = self.uploads.get(UploadId)
        if upload is None:
            raise client_error("NoSuchUpload", 404, "CompleteMultipartUpload")
        with self._lock:
            if IfNoneMatch == "*" and (Bucket, Key) in self.objects:
                raise client_error("PreconditionFailed", 412, "CompleteMultipartUpload")
            data, digests = b"", b""
            for p in MultipartUpload["Parts"]:
                stored = upload["parts"][p["PartNumber"]]
                if p.get("ChecksumSHA256") != stored["checksum"] or p["ETag"] != stored["etag"]:
                    raise client_error("InvalidPart", 400, "CompleteMultipartUpload")
                data += stored["data"]
                digests += base64.b64decode(stored["checksum"])
            n = len(MultipartUpload["Parts"])
            composite = f"{base64.b64encode(hashlib.sha256(digests).digest()).decode()}-{n}"
            self.store(Bucket, Key, data, upload["metadata"], self.checksum_override.get(Key, composite))
            del self.uploads[UploadId]
        self._lost_response("complete_multipart_upload")
        return {"Key": Key, "ChecksumSHA256": composite}

    def abort_multipart_upload(self, Bucket, Key, UploadId):
        self._call("abort_multipart_upload", {"Bucket": Bucket, "Key": Key, "UploadId": UploadId})
        if self.uploads.pop(UploadId, None) is None:
            raise client_error("NoSuchUpload", 404, "AbortMultipartUpload")
        return {}


# --- helpers -----------------------------------------------------------------


def make_source(tmp_path, files):
    root = tmp_path / "source"
    for name, data in files.items():
        p = root / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    return root


def write_manifest(tmp_path, records, name="manifest.jsonl"):
    path = tmp_path / name
    path.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    return path


def plan_for(tmp_path, root, names, prefix=PREFIX):
    manifest = write_manifest(tmp_path, [{"path": str(root / n)} for n in names])
    return build_plan(load_manifest(str(manifest), str(root)), prefix)


def make_config(tmp_path, **kw):
    defaults = dict(bucket=BUCKET, prefix=PREFIX, journal_path=str(tmp_path / ".local" / "journal.jsonl"),
                    concurrency=1, multipart_threshold=1024 * 1024, part_size=1024 * 1024)
    defaults.update(kw)
    return BackupConfig(**defaults)


def journal_lines(cfg):
    with open(cfg.journal_path, "r", encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


def journal_entries(cfg):
    return [r for r in journal_lines(cfg) if r["type"] == "entry"]


def statuses(report):
    return {r.key: r.status for r in report.results}


def uploaded_object(data):
    """Object as this tool would have written it (checksum + metadata)."""
    return dict(data=data, metadata={"sha256": hashlib.sha256(data).hexdigest()}, checksum=b64sha(data))


# --- manifest and prefix validation ------------------------------------------


@pytest.mark.parametrize("key", ["/abs/key.txt", "a/../b.txt", "..", "", "a//b.txt", "./a.txt"])
def test_manifest_rejects_unsafe_keys(tmp_path, key):
    root = make_source(tmp_path, {"a.txt": b"a"})
    manifest = write_manifest(tmp_path, [{"path": str(root / "a.txt"), "key": key}])
    with pytest.raises(ManifestError):
        load_manifest(str(manifest), str(root))


def test_manifest_requires_source_root_when_key_missing(tmp_path):
    root = make_source(tmp_path, {"a.txt": b"a"})
    manifest = write_manifest(tmp_path, [{"path": str(root / "a.txt")}])
    with pytest.raises(ManifestError, match="source-root"):
        load_manifest(str(manifest), None)


def test_manifest_rejects_path_outside_source_root(tmp_path):
    root = make_source(tmp_path, {"a.txt": b"a"})
    outside = tmp_path / "outside.txt"
    outside.write_bytes(b"x")
    manifest = write_manifest(tmp_path, [{"path": str(outside)}])
    with pytest.raises(ManifestError, match="outside"):
        load_manifest(str(manifest), str(root))


def test_manifest_reports_invalid_json_with_line_number(tmp_path):
    manifest = tmp_path / "manifest.jsonl"
    manifest.write_text('{"path": "a.txt", "key": "a.txt"}\n{not json\n', encoding="utf-8")
    with pytest.raises(ManifestError, match="line 2"):
        load_manifest(str(manifest), None)


def test_manifest_derives_keys_and_resolves_relative_paths(tmp_path):
    root = make_source(tmp_path, {"dir/a.txt": b"a"})
    manifest = write_manifest(tmp_path, [{"path": "dir/a.txt"}, {"path": "dir/a.txt", "key": "other/a.txt"}])
    entries = load_manifest(str(manifest), str(root))
    assert [e.key for e in entries] == ["dir/a.txt", "other/a.txt"]
    assert all(e.path == str(root / "dir" / "a.txt") for e in entries)


def test_normalize_prefix():
    assert normalize_prefix("backups") == "backups/"
    assert normalize_prefix("backups/") == "backups/"
    assert normalize_prefix("backups/2024") == "backups/2024/"
    for bad in ["", "/", "/backups", "backups/../x", "a//b"]:
        with pytest.raises(ManifestError):
            normalize_prefix(bad)


def test_plan_dedupes_identical_entries_and_flags_key_conflicts(tmp_path):
    root = make_source(tmp_path, {"a.txt": b"a", "b.txt": b"b", "c.txt": b"c"})
    manifest = write_manifest(tmp_path, [
        {"path": str(root / "a.txt")},
        {"path": str(root / "a.txt")},  # identical duplicate
        {"path": str(root / "b.txt"), "key": "same.txt"},
        {"path": str(root / "c.txt"), "key": "same.txt"},  # different path, same key
    ])
    plan = build_plan(load_manifest(str(manifest), str(root)), PREFIX)
    assert [e.key for e in plan.entries] == ["a.txt"]
    assert {(c.key, c.status) for c in plan.conflicts} == {("backups/same.txt", CONFLICT)}
    assert len(plan.conflicts) == 2

    s3 = FakeS3()
    cfg = make_config(tmp_path)
    report = run_backup(s3, cfg, plan)
    assert statuses(report) == {"backups/a.txt": UPLOADED, "backups/same.txt": CONFLICT}
    assert (BUCKET, "backups/same.txt") not in s3.objects
    assert len(s3.ops("put_object")) == 1
    assert report.exit_code == 1


# --- dry run -----------------------------------------------------------------


def test_dry_run_only_reads_and_writes_no_journal(tmp_path):
    root = make_source(tmp_path, {"new.txt": b"new", "same.txt": b"same", "diff.txt": b"local"})
    s3 = FakeS3()
    s3.store(BUCKET, "backups/same.txt", **uploaded_object(b"same"))
    s3.store(BUCKET, "backups/diff.txt", **uploaded_object(b"remote"))
    cfg = make_config(tmp_path, dry_run=True)

    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["new.txt", "same.txt", "diff.txt"]))

    assert statuses(report) == {"backups/new.txt": UPLOAD, "backups/same.txt": MATCH, "backups/diff.txt": CONFLICT}
    assert s3.write_calls == []
    assert {op for op, _ in s3.calls} == {"head_object"}
    assert all(p["ChecksumMode"] == "ENABLED" for _, p in s3.calls)
    assert not os.path.exists(cfg.journal_path)
    assert not (tmp_path / ".local").exists()
    text = format_report(report, cfg)
    assert "Dry run plan for s3://example-bucket/backups/" in text
    assert "backups/diff.txt" in text
    assert report.exit_code == 1


def test_dry_run_reports_journal_skips_without_touching_journal(tmp_path):
    root = make_source(tmp_path, {"a.txt": b"a", "b.txt": b"b"})
    s3 = FakeS3()
    run_backup(s3, make_config(tmp_path), plan_for(tmp_path, root, ["a.txt"]))
    cfg = make_config(tmp_path, dry_run=True)
    before = open(cfg.journal_path, "rb").read()
    s3.calls.clear()

    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["a.txt", "b.txt"]))

    assert statuses(report) == {"backups/a.txt": JOURNAL_SKIP, "backups/b.txt": UPLOAD}
    assert s3.write_calls == []
    assert open(cfg.journal_path, "rb").read() == before
    assert "journal skip:" in format_report(report, cfg)


# --- journal binding ---------------------------------------------------------


def test_single_part_upload_uses_checksum_and_conditional_write(tmp_path):
    data = b"hello backup"
    root = make_source(tmp_path, {"a.txt": data})
    s3 = FakeS3()
    cfg = make_config(tmp_path)
    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["a.txt"]))

    assert statuses(report) == {"backups/a.txt": UPLOADED}
    (_, params), = s3.ops("put_object")
    assert params["IfNoneMatch"] == "*"
    assert params["ChecksumAlgorithm"] == "SHA256"
    assert params["ChecksumSHA256"] == b64sha(data)
    assert params["Metadata"] == {"sha256": hashlib.sha256(data).hexdigest()}
    header, entry = journal_lines(cfg)
    assert header == {"type": "header", "version": 1, "bucket": BUCKET, "prefix": PREFIX}
    assert entry["key"] == "backups/a.txt"
    assert entry["sha256"] == hashlib.sha256(data).hexdigest()
    assert entry["s3_checksum_sha256"] == b64sha(data)
    assert entry["size"] == len(data)
    assert entry["mtime_ns"] == os.stat(root / "a.txt").st_mtime_ns
    assert "timestamp" in entry


@pytest.mark.parametrize("change", [{"bucket": "example-bucket-2"}, {"prefix": "backups-2/"}])
def test_journal_bound_to_destination_refuses_and_skips_nothing(tmp_path, change):
    root = make_source(tmp_path, {"a.txt": b"a"})
    run_backup(FakeS3(), make_config(tmp_path), plan_for(tmp_path, root, ["a.txt"]))

    other_prefix = change.get("prefix", PREFIX)
    s3 = FakeS3()
    cfg = make_config(tmp_path, **change)
    for dry_run in (True, False):
        cfg.dry_run = dry_run
        with pytest.raises(JournalError, match="belongs to"):
            run_backup(s3, cfg, plan_for(tmp_path, root, ["a.txt"], prefix=other_prefix))
    assert s3.calls == []
    assert len(journal_entries(make_config(tmp_path))) == 1

    # a fresh journal for the new destination uploads the file instead of skipping it
    cfg2 = make_config(tmp_path, journal_path=str(tmp_path / ".local" / "other.jsonl"), **change)
    report = run_backup(s3, cfg2, plan_for(tmp_path, root, ["a.txt"], prefix=other_prefix))
    assert [r.status for r in report.results] == [UPLOADED]


def test_cli_refuses_mismatched_journal(tmp_path, monkeypatch, capsys):
    root = make_source(tmp_path, {"a.txt": b"a"})
    manifest = write_manifest(tmp_path, [{"path": str(root / "a.txt")}])
    journal = tmp_path / ".local" / "journal.jsonl"
    s3 = FakeS3()
    monkeypatch.setattr(s3_backup, "make_s3_client", lambda profile, region: s3)
    base = ["--manifest", str(manifest), "--source-root", str(root), "--profile", "example",
            "--region", "us-east-1", "--prefix", "backups", "--journal", str(journal)]

    assert s3_backup.main(base + ["--bucket", BUCKET]) == 0
    s3.calls.clear()
    assert s3_backup.main(base + ["--bucket", "example-bucket-2"]) == 2
    assert s3.calls == []


def test_cli_dry_run_prints_plan(tmp_path, monkeypatch, capsys):
    root = make_source(tmp_path, {"a.txt": b"a"})
    manifest = write_manifest(tmp_path, [{"path": str(root / "a.txt")}])
    s3 = FakeS3()
    seen = {}

    def fake_client(profile, region):
        seen["args"] = (profile, region)
        return s3

    monkeypatch.setattr(s3_backup, "make_s3_client", fake_client)
    rc = s3_backup.main(["--manifest", str(manifest), "--source-root", str(root), "--profile", "example",
                         "--region", "us-east-1", "--bucket", BUCKET, "--prefix", "backups",
                         "--journal", str(tmp_path / ".local" / "j.jsonl"), "--dry-run"])
    assert rc == 0
    assert seen["args"] == ("example", "us-east-1")
    out = capsys.readouterr().out
    assert "Dry run plan for s3://example-bucket/backups/" in out
    assert s3.write_calls == []
    assert not (tmp_path / ".local").exists()


def test_cli_invalid_manifest_exits_before_s3(tmp_path, monkeypatch):
    root = make_source(tmp_path, {"a.txt": b"a"})
    manifest = write_manifest(tmp_path, [{"path": str(root / "a.txt"), "key": "../escape.txt"}])
    monkeypatch.setattr(s3_backup, "make_s3_client", lambda p, r: pytest.fail("client must not be created"))
    rc = s3_backup.main(["--manifest", str(manifest), "--profile", "example", "--bucket", BUCKET,
                         "--prefix", "backups/", "--journal", str(tmp_path / "j.jsonl")])
    assert rc == 2


# --- existing objects --------------------------------------------------------


@pytest.mark.parametrize("variant", ["checksum_and_metadata", "checksum_only", "metadata_only"])
def test_existing_matching_object_is_verified_and_not_rewritten(tmp_path, variant):
    data = b"already there"
    root = make_source(tmp_path, {"a.txt": data})
    s3 = FakeS3()
    obj = uploaded_object(data)
    if variant == "checksum_only":
        obj["metadata"] = {}
    if variant == "metadata_only":
        obj["checksum"] = None
    s3.store(BUCKET, "backups/a.txt", **obj)
    cfg = make_config(tmp_path)

    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["a.txt"]))

    assert statuses(report) == {"backups/a.txt": MATCH}
    assert s3.write_calls == []
    assert journal_entries(cfg) == []
    assert report.exit_code == 0


@pytest.mark.parametrize("remote", [
    uploaded_object(b"different content"),  # size differs
    uploaded_object(b"same size but diff"[:13]),  # same size, different hash
    dict(data=b"already there", metadata={}, checksum=None),  # cannot verify
])
def test_existing_different_or_unverifiable_object_is_conflict(tmp_path, remote):
    root = make_source(tmp_path, {"a.txt": b"already there"})
    s3 = FakeS3()
    s3.store(BUCKET, "backups/a.txt", **remote)
    original = s3.objects[(BUCKET, "backups/a.txt")]["data"]
    cfg = make_config(tmp_path)

    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["a.txt"]))

    assert statuses(report) == {"backups/a.txt": CONFLICT}
    assert s3.write_calls == []
    assert s3.objects[(BUCKET, "backups/a.txt")]["data"] == original
    assert journal_entries(cfg) == []
    assert report.exit_code == 1
    assert "backups/a.txt" in format_report(report, cfg)


def test_existing_multipart_object_matches_by_composite_checksum(tmp_path):
    data = os.urandom(100)
    root = make_source(tmp_path, {"big.bin": data})
    parts = [data[i:i + 32] for i in range(0, len(data), 32)]
    joined = b"".join(hashlib.sha256(p).digest() for p in parts)
    composite = f"{b64sha(joined)}-{len(parts)}"
    s3 = FakeS3()
    s3.store(BUCKET, "backups/big.bin", data, {}, composite)

    report = run_backup(s3, make_config(tmp_path, multipart_threshold=64, part_size=32),
                        plan_for(tmp_path, root, ["big.bin"]))
    assert statuses(report) == {"backups/big.bin": MATCH}
    assert s3.write_calls == []


# --- conditional write races -------------------------------------------------


def _race_hook(op_name, data):
    def hook(fake, op, params):
        if op == op_name and (BUCKET, params["Key"]) not in fake.objects:
            fake.store(BUCKET, params["Key"], **uploaded_object(data))
    return hook


@pytest.mark.parametrize("other_data,expected", [(b"local data", MATCH), (b"other data", CONFLICT)])
def test_412_race_on_put_is_reclassified(tmp_path, other_data, expected):
    root = make_source(tmp_path, {"a.txt": b"local data"})
    s3 = FakeS3(hook=_race_hook("put_object", other_data))
    cfg = make_config(tmp_path)

    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["a.txt"]))

    assert statuses(report) == {"backups/a.txt": expected}
    assert "created concurrently" in report.results[0].reason
    puts = s3.ops("put_object")
    assert len(puts) == 1 and puts[0][1]["IfNoneMatch"] == "*"
    assert s3.objects[(BUCKET, "backups/a.txt")]["data"] == other_data
    assert journal_entries(cfg) == []


@pytest.mark.parametrize("other_data,expected", [(None, MATCH), (b"x" * 100, CONFLICT)])
def test_412_race_on_multipart_complete_aborts_and_reclassifies(tmp_path, other_data, expected):
    data = os.urandom(100)
    root = make_source(tmp_path, {"big.bin": data})
    s3 = FakeS3(hook=_race_hook("complete_multipart_upload", other_data or data))
    cfg = make_config(tmp_path, multipart_threshold=64, part_size=32)

    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["big.bin"]))

    assert statuses(report) == {"backups/big.bin": expected}
    assert len(s3.ops("complete_multipart_upload")) == 1
    assert s3.ops("complete_multipart_upload")[0][1]["IfNoneMatch"] == "*"
    assert len(s3.ops("abort_multipart_upload")) == 1
    assert s3.uploads == {}


# --- interrupted runs and resume ---------------------------------------------


def test_crash_after_first_file_then_resume(tmp_path):
    root = make_source(tmp_path, {"a.txt": b"a", "b.txt": b"b", "c.txt": b"c"})
    names = ["a.txt", "b.txt", "c.txt"]
    cfg = make_config(tmp_path)

    def crash_on_second_put(fake, op, params):
        if op == "put_object" and params["Key"] == "backups/b.txt":
            raise Crash()

    s3 = FakeS3(hook=crash_on_second_put)
    with pytest.raises(Crash):
        run_backup(s3, cfg, plan_for(tmp_path, root, names))
    assert [e["key"] for e in journal_entries(cfg)] == ["backups/a.txt"]
    assert (BUCKET, "backups/c.txt") not in s3.objects

    s3.hook = None
    s3.calls.clear()
    report = run_backup(s3, cfg, plan_for(tmp_path, root, names))

    assert statuses(report) == {"backups/a.txt": JOURNAL_SKIP, "backups/b.txt": UPLOADED,
                                "backups/c.txt": UPLOADED}
    assert [p["Key"] for _, p in s3.ops("put_object")] == ["backups/b.txt", "backups/c.txt"]
    keys = [e["key"] for e in journal_entries(cfg)]
    assert sorted(keys) == ["backups/a.txt", "backups/b.txt", "backups/c.txt"]
    assert len(journal_lines(cfg)) == 4  # one header, no duplicates

    # a third run skips everything and adds nothing
    s3.calls.clear()
    report = run_backup(s3, cfg, plan_for(tmp_path, root, names))
    assert set(statuses(report).values()) == {JOURNAL_SKIP}
    assert s3.calls == []
    assert len(journal_lines(cfg)) == 4


def test_upload_succeeded_but_not_journaled_resumes_as_match(tmp_path):
    root = make_source(tmp_path, {"a.txt": b"a"})
    cfg = make_config(tmp_path)

    def crash_on_verify(fake, op, params):
        if op == "head_object" and (BUCKET, params["Key"]) in fake.objects:
            raise Crash()

    s3 = FakeS3(hook=crash_on_verify)
    with pytest.raises(Crash):
        run_backup(s3, cfg, plan_for(tmp_path, root, ["a.txt"]))
    assert journal_entries(cfg) == []
    s3.hook = None
    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["a.txt"]))
    assert statuses(report) == {"backups/a.txt": MATCH}
    assert len(s3.ops("put_object")) == 1


@pytest.mark.parametrize("failure", ["crash", "client_error"])
def test_failure_mid_multipart_aborts_then_resume_completes(tmp_path, failure):
    big = os.urandom(100)
    root = make_source(tmp_path, {"small.txt": b"small", "big.bin": big})
    names = ["small.txt", "big.bin"]
    cfg = make_config(tmp_path, multipart_threshold=64, part_size=32)

    def fail_part_two(fake, op, params):
        if op == "upload_part" and params["PartNumber"] == 2:
            if failure == "crash":
                raise Crash()
            raise client_error("InternalError", 500, "UploadPart")

    s3 = FakeS3(hook=fail_part_two)
    if failure == "crash":
        with pytest.raises(Crash):
            run_backup(s3, cfg, plan_for(tmp_path, root, names))
    else:
        report = run_backup(s3, cfg, plan_for(tmp_path, root, names))
        assert statuses(report)["backups/big.bin"] == ERROR
        assert report.exit_code == 1
    assert len(s3.ops("abort_multipart_upload")) == 1
    assert s3.uploads == {}
    assert (BUCKET, "backups/big.bin") not in s3.objects
    assert [e["key"] for e in journal_entries(cfg)] == ["backups/small.txt"]

    s3.hook = None
    report = run_backup(s3, cfg, plan_for(tmp_path, root, names))
    assert statuses(report) == {"backups/small.txt": JOURNAL_SKIP, "backups/big.bin": UPLOADED}
    assert s3.objects[(BUCKET, "backups/big.bin")]["data"] == big
    assert sorted(e["key"] for e in journal_entries(cfg)) == ["backups/big.bin", "backups/small.txt"]


# --- content and checksum handling -------------------------------------------


def test_duplicate_content_at_two_keys_uploads_both(tmp_path):
    root = make_source(tmp_path, {"one/a.txt": b"same bytes", "two/a.txt": b"same bytes"})
    cfg = make_config(tmp_path)
    report = run_backup(FakeS3(), cfg, plan_for(tmp_path, root, ["one/a.txt", "two/a.txt"]))
    assert statuses(report) == {"backups/one/a.txt": UPLOADED, "backups/two/a.txt": UPLOADED}
    assert len(journal_entries(cfg)) == 2


def test_multipart_upload_composite_checksum_verified(tmp_path):
    data = os.urandom(100)  # 32 + 32 + 32 + 4 bytes
    root = make_source(tmp_path, {"big.bin": data})
    s3 = FakeS3()
    cfg = make_config(tmp_path, multipart_threshold=64, part_size=32)

    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["big.bin"]))

    assert statuses(report) == {"backups/big.bin": UPLOADED}
    parts = [data[i:i + 32] for i in range(0, len(data), 32)]
    expected = f"{b64sha(b''.join(hashlib.sha256(p).digest() for p in parts))}-4"
    stored = s3.objects[(BUCKET, "backups/big.bin")]
    assert stored["data"] == data
    assert stored["checksum"] == expected
    assert stored["metadata"] == {"sha256": hashlib.sha256(data).hexdigest()}
    (_, create), = s3.ops("create_multipart_upload")
    assert create["ChecksumAlgorithm"] == "SHA256"
    assert create["ChecksumType"] == "COMPOSITE"
    assert [p["ChecksumSHA256"] for _, p in s3.ops("upload_part")] == [b64sha(p) for p in parts]
    assert s3.ops("put_object") == []
    (entry,) = journal_entries(cfg)
    assert entry["s3_checksum_sha256"] == expected and entry["multipart"] is True


@pytest.mark.parametrize("threshold", [1024 * 1024, 64])
def test_server_checksum_mismatch_is_error_and_not_journaled(tmp_path, threshold):
    root = make_source(tmp_path, {"big.bin": os.urandom(100)})
    s3 = FakeS3()
    s3.checksum_override["backups/big.bin"] = b64sha(b"something else")
    cfg = make_config(tmp_path, multipart_threshold=threshold, part_size=32)

    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["big.bin"]))

    assert statuses(report) == {"backups/big.bin": ERROR}
    assert "verification failed" in report.results[0].reason
    assert journal_entries(cfg) == []
    assert report.exit_code == 1


@pytest.mark.parametrize("new_data,expected", [(b"original", MATCH), (b"modified", CONFLICT)])
def test_local_file_changed_after_journaling_is_reprocessed(tmp_path, new_data, expected):
    root = make_source(tmp_path, {"a.txt": b"original"})
    s3 = FakeS3()
    cfg = make_config(tmp_path)
    run_backup(s3, cfg, plan_for(tmp_path, root, ["a.txt"]))

    path = root / "a.txt"
    st = os.stat(path)
    path.write_bytes(new_data)
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns + 10**9))
    s3.calls.clear()

    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["a.txt"]))

    assert statuses(report) == {"backups/a.txt": expected}
    assert [p["Key"] for _, p in s3.ops("head_object")] == ["backups/a.txt"]
    assert s3.write_calls == []
    assert s3.objects[(BUCKET, "backups/a.txt")]["data"] == b"original"


def test_truncated_journal_line_is_ignored(tmp_path):
    root = make_source(tmp_path, {"a.txt": b"a", "b.txt": b"b"})
    s3 = FakeS3()
    cfg = make_config(tmp_path)
    run_backup(s3, cfg, plan_for(tmp_path, root, ["a.txt"]))
    with open(cfg.journal_path, "a", encoding="utf-8") as fh:
        fh.write('{"type": "entry", "key": "backups/b.t')  # interrupted write, no newline

    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["a.txt", "b.txt"]))

    assert statuses(report) == {"backups/a.txt": JOURNAL_SKIP, "backups/b.txt": UPLOADED}
    with open(cfg.journal_path, "r", encoding="utf-8") as fh:
        raw = fh.read().splitlines()
    assert len(raw) == 4
    assert raw[2].startswith('{"type": "entry", "key": "backups/b.t')
    assert json.loads(raw[3])["key"] == "backups/b.txt"

    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["a.txt", "b.txt"]))
    assert set(statuses(report).values()) == {JOURNAL_SKIP}


def test_missing_local_file_is_error(tmp_path):
    root = make_source(tmp_path, {"a.txt": b"a"})
    manifest = write_manifest(tmp_path, [{"path": str(root / "a.txt")}, {"path": str(root / "gone.txt")}])
    plan = build_plan(load_manifest(str(manifest), str(root)), PREFIX)
    report = run_backup(FakeS3(), make_config(tmp_path), plan)
    assert statuses(report) == {"backups/a.txt": UPLOADED, "backups/gone.txt": ERROR}
    assert report.exit_code == 1


def test_concurrent_uploads_journal_each_file_once(tmp_path):
    files = {f"f{i}.txt": f"content {i}".encode() for i in range(20)}
    root = make_source(tmp_path, files)
    cfg = make_config(tmp_path, concurrency=4)
    report = run_backup(FakeS3(), cfg, plan_for(tmp_path, root, sorted(files)))
    assert set(statuses(report).values()) == {UPLOADED}
    keys = [e["key"] for e in journal_entries(cfg)]
    assert sorted(keys) == sorted(f"backups/{n}" for n in files)



# --- review fixes ------------------------------------------------------------


def _composite(data, part_size):
    parts = [data[i:i + part_size] for i in range(0, len(data), part_size)]
    return f"{b64sha(b''.join(hashlib.sha256(p).digest() for p in parts))}-{len(parts)}"


def test_comparable_checksum_overrides_matching_metadata(tmp_path):
    data = b"local content"
    other = b"other content"  # same size
    assert len(data) == len(other)
    root = make_source(tmp_path, {"a.txt": data})
    s3 = FakeS3()
    s3.store(BUCKET, "backups/a.txt", data,
             metadata={"sha256": hashlib.sha256(data).hexdigest()}, checksum=b64sha(other))
    cfg = make_config(tmp_path)

    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["a.txt"]))

    assert statuses(report) == {"backups/a.txt": CONFLICT}
    assert "ChecksumSHA256 does not match" in report.results[0].reason
    assert s3.write_calls == []


def test_classify_remote_composite_checksum_rules():
    data = os.urandom(100)
    digest = s3_backup.LocalDigest(
        size=len(data), sha256_hex=hashlib.sha256(data).hexdigest(), sha256_b64=b64sha(data),
        part_b64=[b64sha(data[i:i + 32]) for i in range(0, len(data), 32)])
    meta = {"sha256": digest.sha256_hex}
    base = {"ContentLength": len(data)}
    # same part count: the checksum decides, even against matching metadata
    wrong = _composite(os.urandom(100), 32)
    assert s3_backup.classify_remote({**base, "ChecksumSHA256": wrong, "Metadata": meta}, digest)[0] is False
    assert s3_backup.classify_remote({**base, "ChecksumSHA256": _composite(data, 32)}, digest)[0] is True
    # different part count: not comparable, metadata decides
    other_parts = _composite(data, 50)
    assert s3_backup.classify_remote({**base, "ChecksumSHA256": other_parts, "Metadata": meta}, digest)[0] is True
    ok, reason = s3_backup.classify_remote({**base, "ChecksumSHA256": other_parts}, digest)
    assert ok is False and "cannot verify" in reason
    bad_meta = {"sha256": "0" * 64}
    assert s3_backup.classify_remote({**base, "ChecksumSHA256": other_parts, "Metadata": bad_meta}, digest)[0] is False


def test_botocore_accepts_checksum_type_composite():
    import botocore.session
    members = botocore.session.get_session().get_service_model("s3").operation_model(
        "CreateMultipartUpload").input_shape.members
    assert "COMPOSITE" in members["ChecksumType"].enum


def _capture_runner(monkeypatch):
    holder = {}

    class RecordingRunner(s3_backup.BackupRunner):
        def __init__(self, *a, **kw):
            super().__init__(*a, **kw)
            holder["runner"] = self

    monkeypatch.setattr(s3_backup, "BackupRunner", RecordingRunner)
    return holder


def test_stop_event_mid_multipart_aborts_and_journals_nothing(tmp_path, monkeypatch):
    root = make_source(tmp_path, {"big.bin": os.urandom(100)})
    holder = _capture_runner(monkeypatch)

    def stop_during_part_two(fake, op, params):
        if op == "upload_part" and params["PartNumber"] == 2:
            holder["runner"].stop_event.set()

    s3 = FakeS3(hook=stop_during_part_two)
    cfg = make_config(tmp_path, multipart_threshold=64, part_size=32)
    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["big.bin"]))

    assert report.results == []
    assert len(s3.ops("upload_part")) == 2
    assert s3.ops("complete_multipart_upload") == []
    assert len(s3.ops("abort_multipart_upload")) == 1
    assert s3.uploads == {}
    assert (BUCKET, "backups/big.bin") not in s3.objects
    assert journal_entries(cfg) == []


def test_ctrl_c_in_main_thread_stops_and_aborts_multipart(tmp_path, monkeypatch):
    root = make_source(tmp_path, {"big.bin": os.urandom(100)})
    holder = _capture_runner(monkeypatch)
    in_part = threading.Event()

    def interrupted_as_completed(futures):
        assert in_part.wait(5)
        raise KeyboardInterrupt
        yield  # pragma: no cover

    def block_in_part_one(fake, op, params):
        if op == "upload_part" and params["PartNumber"] == 1:
            in_part.set()
            assert holder["runner"].stop_event.wait(5)

    monkeypatch.setattr(s3_backup, "as_completed", interrupted_as_completed)
    s3 = FakeS3(hook=block_in_part_one)
    cfg = make_config(tmp_path, multipart_threshold=64, part_size=32)
    with pytest.raises(KeyboardInterrupt):
        run_backup(s3, cfg, plan_for(tmp_path, root, ["big.bin"]))

    assert len(s3.ops("upload_part")) == 1
    assert len(s3.ops("abort_multipart_upload")) == 1
    assert s3.uploads == {}
    assert journal_entries(cfg) == []


@pytest.mark.parametrize("op,threshold", [("put_object", 1024 * 1024), ("complete_multipart_upload", 64)])
def test_lost_response_after_server_success_resumes_as_match(tmp_path, caplog, op, threshold):
    data = os.urandom(100)
    root = make_source(tmp_path, {"big.bin": data})
    s3 = FakeS3()
    s3.fail_after_success.add(op)
    cfg = make_config(tmp_path, multipart_threshold=threshold, part_size=32)

    with caplog.at_level("INFO"):
        report = run_backup(s3, cfg, plan_for(tmp_path, root, ["big.bin"]))

    assert statuses(report) == {"backups/big.bin": ERROR}
    assert s3.objects[(BUCKET, "backups/big.bin")]["data"] == data
    assert journal_entries(cfg) == []
    assert "abort it manually" not in caplog.text
    if op == "complete_multipart_upload":
        assert len(s3.ops("abort_multipart_upload")) == 1
        assert "already completed or no longer exists" in caplog.text

    s3.fail_after_success.clear()
    s3.calls.clear()
    report = run_backup(s3, cfg, plan_for(tmp_path, root, ["big.bin"]))
    assert statuses(report) == {"backups/big.bin": MATCH}
    assert s3.write_calls == []


def test_fake_head_lowercases_metadata_keys(tmp_path):
    data = b"already there"
    root = make_source(tmp_path, {"a.txt": data})
    s3 = FakeS3()
    s3.store(BUCKET, "backups/a.txt", data, metadata={"SHA256": hashlib.sha256(data).hexdigest()})
    assert s3.head_object(Bucket=BUCKET, Key="backups/a.txt")["Metadata"] == {
        "sha256": hashlib.sha256(data).hexdigest()}
    report = run_backup(s3, make_config(tmp_path), plan_for(tmp_path, root, ["a.txt"]))
    assert statuses(report) == {"backups/a.txt": MATCH}


def test_fake_upload_part_validates_upload_binding_and_checksum():
    s3 = FakeS3()
    upload_id = s3.create_multipart_upload(Bucket=BUCKET, Key="backups/a", ChecksumAlgorithm="SHA256")["UploadId"]
    with pytest.raises(ClientError, match="NoSuchUpload"):
        s3.upload_part(Bucket=BUCKET, Key="backups/b", UploadId=upload_id, PartNumber=1,
                       Body=b"x", ChecksumSHA256=b64sha(b"x"))
    with pytest.raises(ClientError, match="NoSuchUpload"):
        s3.upload_part(Bucket="example-bucket-2", Key="backups/a", UploadId=upload_id, PartNumber=1,
                       Body=b"x", ChecksumSHA256=b64sha(b"x"))
    with pytest.raises(ClientError, match="InvalidRequest"):
        s3.upload_part(Bucket=BUCKET, Key="backups/a", UploadId=upload_id, PartNumber=1, Body=b"x")
    s3.upload_part(Bucket=BUCKET, Key="backups/a", UploadId=upload_id, PartNumber=1,
                   Body=b"x", ChecksumSHA256=b64sha(b"x"))


def _cli_args(tmp_path, root, *extra, profile="example"):
    manifest = write_manifest(tmp_path, [{"path": str(root / "a.txt")}])
    return ["--manifest", str(manifest), "--source-root", str(root), "--profile", profile,
            "--region", "us-east-1", "--bucket", BUCKET, "--prefix", "backups",
            "--journal", str(tmp_path / ".local" / "j.jsonl"), "--dry-run", *extra]


@pytest.mark.parametrize("size", ["4", "513"])
def test_cli_rejects_part_size_out_of_range(tmp_path, monkeypatch, capsys, size):
    root = make_source(tmp_path, {"a.txt": b"a"})
    monkeypatch.setattr(s3_backup, "make_s3_client", lambda p, r: pytest.fail("client must not be created"))
    with pytest.raises(SystemExit) as exc:
        s3_backup.main(_cli_args(tmp_path, root, "--part-size-mb", size))
    assert exc.value.code == 2
    assert "between 5 and 512" in capsys.readouterr().err


def test_cli_accepts_max_part_size(tmp_path, monkeypatch):
    root = make_source(tmp_path, {"a.txt": b"a"})
    monkeypatch.setattr(s3_backup, "make_s3_client", lambda p, r: FakeS3())
    assert s3_backup.main(_cli_args(tmp_path, root, "--part-size-mb", "512")) == 0


@pytest.mark.parametrize("profile", ["", "   "])
def test_cli_rejects_blank_profile(tmp_path, monkeypatch, capsys, profile):
    root = make_source(tmp_path, {"a.txt": b"a"})
    monkeypatch.setattr(s3_backup, "make_s3_client", lambda p, r: pytest.fail("client must not be created"))
    with pytest.raises(SystemExit) as exc:
        s3_backup.main(_cli_args(tmp_path, root, profile=profile))
    assert exc.value.code == 2
    assert "--profile must be non-empty" in capsys.readouterr().err


def test_manifest_rejects_symlink_pointing_outside_root(tmp_path):
    root = make_source(tmp_path, {"inside.txt": b"in"})
    outside_dir = tmp_path / "outside"
    outside_dir.mkdir()
    (outside_dir / "secret.txt").write_bytes(b"x")
    (root / "link.txt").symlink_to(outside_dir / "secret.txt")
    (root / "linkdir").symlink_to(outside_dir, target_is_directory=True)
    (root / "inner-link.txt").symlink_to(root / "inside.txt")

    for name in ["link.txt", "linkdir/secret.txt"]:
        manifest = write_manifest(tmp_path, [{"path": str(root / name)}])
        with pytest.raises(ManifestError, match="symlink"):
            load_manifest(str(manifest), str(root))

    manifest = write_manifest(tmp_path, [{"path": str(root / "inner-link.txt")}])
    assert [e.key for e in load_manifest(str(manifest), str(root))] == ["inner-link.txt"]


@pytest.mark.parametrize("exc", [
    s3_backup.ProfileNotFound(profile="example"),
    s3_backup.NoCredentialsError(),
    PermissionError("config file not readable"),
])
def test_cli_client_setup_errors_exit_2(tmp_path, monkeypatch, caplog, capsys, exc):
    root = make_source(tmp_path, {"a.txt": b"a"})

    def failing_client(profile, region):
        raise exc

    monkeypatch.setattr(s3_backup, "make_s3_client", failing_client)
    assert s3_backup.main(_cli_args(tmp_path, root)) == 2
    assert "Cannot create S3 client for profile 'example'" in caplog.text
    assert capsys.readouterr().out == ""
