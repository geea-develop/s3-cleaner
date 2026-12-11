## S3 Cleaner

Find and manage duplicate objects in Amazon S3 buckets. Includes a CLI scanner and a Streamlit dashboard.

### Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Copy `.env.example` to `.env` and configure your AWS profile/region.

### Architecture

```
src/
├── s3_analyzer.py          # CLI orchestrator
├── s3_duplicate_finder.py  # Core duplicate detection (hash-based)
├── s3_backup.py            # Manifest-driven backup uploader
├── scan_store.py           # Per-scan DB management
└── app.py                  # Streamlit dashboard
.local/
├── scans.db                # Scan registry
└── scan_NNN.db             # Per-scan data (groups, objects, progress)
```

Each scan gets its own SQLite database for isolation. Only one scan runs at a time; interrupted scans can be resumed with `--resume`.

### CLI Usage

```bash
# Scan a bucket
python src/s3_analyzer.py duplicates --db .local --buckets my-bucket

# Resume an interrupted scan
python src/s3_analyzer.py duplicates --db .local --resume

# Skip large files (e.g. drone videos)
python src/s3_analyzer.py duplicates --db .local --buckets my-bucket --max-kb 102400

# Cleanup duplicates (dry run)
python src/s3_analyzer.py cleanup --db .local --bucket my-bucket --dry-run

# Restore deleted objects via versioning
python src/s3_analyzer.py restore --db .local --bucket my-bucket --dry-run
```

### Backup uploader

`src/s3_backup.py` (`s3-backup` script) uploads files listed in a JSON Lines manifest without ever overwriting an existing object. It shares `make_s3_client` with the duplicate finder.

```bash
# manifest.jsonl: {"path": "photos/a.jpg"} or {"path": "photos/a.jpg", "key": "2024/a.jpg"}
# Preview: HEAD requests only, no writes, no journal
s3-backup --manifest .local/manifest.jsonl --source-root ./photos \
  --profile example --region us-east-1 --bucket example-bucket --prefix backups/ \
  --journal .local/backup-journal.jsonl --dry-run

# Upload (rerun the same command to resume)
s3-backup --manifest .local/manifest.jsonl --source-root ./photos \
  --profile example --region us-east-1 --bucket example-bucket --prefix backups/ \
  --journal .local/backup-journal.jsonl
```

- Each key is checked first. Missing keys are uploaded; existing keys count as a verified match only if size and SHA-256 agree. When the object has a comparable S3 `ChecksumSHA256` (a full-object checksum, or a composite `-N` checksum whose part count matches the local `--part-size-mb`), that checksum decides and `sha256` metadata is ignored. Metadata is used only when there is no checksum or the part count differs. Anything else is a conflict and is left untouched.
- Uploads send SHA-256 checksums, use `IfNoneMatch='*'`, and are verified with HEAD afterwards. Files at or above `--multipart-threshold-mb` (default 64) use multipart uploads (`ChecksumType=COMPOSITE`) with `--part-size-mb` parts (default 16, max 512; each worker holds one part in memory). Failed or interrupted multipart uploads, including Ctrl-C, are aborted between parts.
- Add an `AbortIncompleteMultipartUpload` lifecycle rule to the bucket (for example after 7 days). A hard kill or network loss can still leave an incomplete upload behind, and S3 bills for its stored parts until it is aborted.
- The journal records verified uploads and is bound to the bucket and prefix in its header. A journal from another destination is refused. A file is skipped from the journal only if its path, size and mtime are unchanged.
- Journaled files are trusted without a new HEAD request. The tool does not detect local content that changed while size and mtime were preserved, or objects that were deleted or replaced in S3 after they were journaled. Use a fresh journal to re-check everything.
- With `--source-root`, entries without `key` must resolve (after following symlinks) inside the root.
- Exit code is 1 if there are conflicts or errors, 2 for invalid arguments, manifest, journal, or AWS profile/credential setup.
- Keep manifests, journals and logs in `.local/` (gitignored). They contain local paths, and the conflict and error lines of the report also print local paths.

### Streamlit Dashboard

```bash
streamlit run src/app.py
```

Features: scan/resume from UI, live log streaming, snapshot selector, duplicate groups view, wasted space metrics.

### Environment Variables

| Variable | Default | Description |
|---|---|---|
| `S3_BUCKETS` | — | Space-separated bucket list |
| `S3_PROFILE` / `AWS_PROFILE` | — | AWS profile name |
| `S3_REGION` / `AWS_DEFAULT_REGION` | — | AWS region |
| `S3_MAX_KB` | unlimited | Skip files larger than this (KB) |
| `S3_MIN_KB` | unlimited | Skip files smaller than this (KB) |
| `S3_LARGE_FILE_MB` | `5` | Show hash progress for files ≥ this size |
| `S3_CONCURRENCY` | `8` | Concurrent operations |
| `S3_VERBOSE` | `false` | Verbose logging |

### Size Filters

Arguments are in kilobytes: `--max-kb 1024` = 1 MB, `--max-kb 102400` = 100 MB.

Useful for skipping large video files that take minutes to hash over S3.

### Debugging Stuck Processes

```bash
# See what a stuck Python process is doing (exact line + thread)
sudo py-spy dump --pid <PID>

# Live "top" view of Python threads
sudo py-spy top --pid <PID>

# General system/process monitor (TUI)
btop

# Web-based system monitor (http://localhost:61208)
glances -w
```

### Tests

```bash
python -m pytest tests/
```
