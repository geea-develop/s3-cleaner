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
