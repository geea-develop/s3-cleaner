# TODO

## Evaluate a reusable S3 backup CLI

- [x] Decide where a manifest-driven uploader belongs and which S3 inventory and checksum utilities it can share with S3 Cleaner.
  - The uploader lives in `src/s3_backup.py` (`s3-backup` script) and shares `make_s3_client` with `s3_duplicate_finder`.
- [x] Accept an explicit source manifest, AWS profile, bucket, and prefix. Add a dry run that shows planned uploads, verified matches, and conflicts without writing to S3.
- [x] Bind the resume journal to the destination bucket and prefix. Test that changing either cannot cause files to be skipped based on an earlier run.
- [x] Verify uploaded checksums and use conditional writes to protect existing objects. Cover interrupted runs, duplicate content, and multipart uploads with synthetic test fixtures.
- [ ] Keep real account and bucket identifiers, personal paths, manifests, catalogs, journals, and logs in private storage. Use example identifiers and synthetic data in public code, documentation, and tests.
  - Code, docs, and tests for the uploader use example identifiers and synthetic `tmp_path` data, and the `--journal` help suggests `.local/`. Where real manifests, catalogs, journals, and logs are stored is an ongoing practice to confirm outside this repo.
