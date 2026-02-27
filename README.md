## S3 Cleaner

This utility helps you find and manage duplicate objects in Amazon S3 buckets:

- **Scan buckets** and detect duplicate objects.
- **Optionally clean up duplicates** (keep one, delete the rest) while logging every deletion.
- **Optionally restore** deleted objects later using S3 versioning.
- **Optionally report** basic statistics about what was cleaned up.

### Configuration

- **.env file**: create a `.env` file in this directory (or set environment variables).
- **Supported environment variables**:
  - `AWS_PROFILE` or `AWS_DEFAULT_PROFILE` — AWS CLI profile name to use.
  - `AWS_REGION` or `AWS_DEFAULT_REGION` — AWS region to use.

Install requirements (includes `pytest` for unit tests):

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 1. Scan buckets and store duplicate groups

You can run the low-level scanner directly; it prints JSON to stdout so
other tools (like the sqlite helper) can ingest the output:

```bash
python s3_duplicate_finder.py --buckets my-bucket-1 my-bucket-2 > results.json
```
Both the standalone scanner and the `s3_analyzer` helper accept optional
size filters.  The arguments are specified in **kilobytes** (KB), so use
`--max-kb 1024` to skip objects larger than 1 MB, for example.

Or use `s3_analyzer.py` to persist duplicates into SQLite:

```bash
python s3_analyzer.py duplicates --buckets my-bucket --db duplicates.db
```

The database schema:

- **`buckets`**: bucket metadata.
- **`groups`**: duplicate groups per bucket (`group_index`).
- **`objects`**: individual S3 keys that belong to each group.
- **`deletions`**: records of objects removed during cleanup (linked back to `objects` via `object_id`).

Helper commands:

```bash
python s3_analyzer.py db-init  --db duplicates.db
python s3_analyzer.py db-list  --db duplicates.db --bucket my-bucket
```

### 2. Optionally clean up duplicates (keep one, delete the rest)

Once duplicates are stored in the database, you can delete redundant objects:

- By default the **first** object in each group is kept; use `--keep last` to retain the last entry.
- Every successful deletion is recorded in the `deletions` table, linked back to the original `objects` row via `object_id`.

**Versioning check**

- Before any destructive work, each bucket is checked to ensure **S3 versioning is enabled**.
- If versioning is not enabled, the bucket is skipped and an error is logged.

**Content verification**

- The script always computes a full SHA‑256 hash of the object to keep and compares every candidate duplicate against it before deletion.
- Any mismatch in content within a group is reported and skipped, so only true byte-identical duplicates are removed.

**Cleanup examples:**

```bash
# Dry run: show what would be deleted
python s3_analyzer.py cleanup --db duplicates.db --bucket my-bucket --dry-run

# Actually delete duplicates, auto-confirming all prompts
python s3_analyzer.py cleanup --db duplicates.db --bucket my-bucket --yes
```

The `deletions` table records:

- `bucket_id` — reference to `buckets`.
- `object_id` — reference to `objects` (duplicate that was removed).
- `key` — S3 object key.
- `deleted_at` — timestamp when deletion was recorded.

You can inspect the raw deletion history:

```bash
python s3_analyzer.py db-deletions --db duplicates.db --bucket my-bucket
```

### 3. Optionally restore deleted objects using S3 versioning

As long as S3 bucket versioning is enabled, you can restore deleted objects by removing their **latest delete marker**. The `restore` command uses the `deletions` table as a source of truth:

```bash
# Preview what would be restored (no S3 changes)
python s3_analyzer.py restore --db duplicates.db --bucket my-bucket --dry-run

# Restore all deleted objects for a bucket
python s3_analyzer.py restore --db duplicates.db --bucket my-bucket --yes

# Restore everything ever recorded in the DB
python s3_analyzer.py restore --db duplicates.db --yes
```

Behavior:

- Reads all rows from `deletions` (optionally filtered by bucket).
- Groups them by bucket/key and, for each key, removes the **latest delete marker** if present.
- Respects `--dry-run` (print only) and `--yes` (skip confirmation for each key).

### 4. Optionally create a cleanup report

The `report` command summarizes what has been deleted so far:

```bash
# Report across all buckets
python s3_analyzer.py report --db duplicates.db

# Report for a single bucket
python s3_analyzer.py report --db duplicates.db --bucket my-bucket
```

It prints:

- **Total deleted objects recorded**.
- **Deleted objects linked to groups** (those with a non-null `object_id`).
- **Total groups with at least one deletion**.
- **Deleted objects per group** (bucket + `group_index`).

### Overriding profile/region on the scanner

You can still override profile/region when running the raw duplicate scanner:

```bash
python s3_duplicate_finder.py --profile myprofile --region us-east-1
```

The scanner no longer exposes a `--sample-bytes` option; sampling is
controlled internally by a fixed constant.

