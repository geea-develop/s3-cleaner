import hashlib
import io
import pytest

from s3_duplicate_finder import (
    is_etag_md5,
    sample_hash,
    full_hash,
    find_duplicates_for_bucket,
)


def test_is_etag_md5():
    assert is_etag_md5('"d41d8cd98f00b204e9800998ecf8427e"') is True
    assert is_etag_md5('d41d8cd98f00b204e9800998ecf8427e') is True
    assert is_etag_md5('"d41d8cd98f00b204e9800998ecf8427e-1"') is False
    assert is_etag_md5(None) is False
    assert is_etag_md5("") is False


class MockS3Client:
    def __init__(self, objects):
        # objects is a dict of key -> bytes
        self.objects = objects

    def get_object(self, Bucket, Key, Range=None):
        if Key not in self.objects:
            raise RuntimeError(f"NoSuchKey: {Key}")
        data = self.objects[Key]
        if Range:
            # Range header looks like "bytes=0-4095"
            prefix = "bytes="
            if Range.startswith(prefix):
                parts = Range[len(prefix) :].split("-")
                start = int(parts[0])
                end = int(parts[1])
                data = data[start : end + 1]
        
        class MockBody:
            def __init__(self, data):
                self._data = data
                self._stream = io.BytesIO(data)

            def read(self, amt=None):
                if amt is None:
                    return self._stream.read()
                return self._stream.read(amt)

        return {"Body": MockBody(data)}

    def get_paginator(self, op):
        class MockPaginator:
            def __init__(self, client):
                self.client = client

            def paginate(self, Bucket, Prefix=None):
                # Returns mocked object metadata list
                contents = []
                for k, v in self.client.objects.items():
                    if Prefix and not k.startswith(Prefix):
                        continue
                    
                    # For simplicity, calculate genuine MD5 for ETag in tests here
                    md5 = hashlib.md5(v).hexdigest()
                    contents.append({"Key": k, "Size": len(v), "ETag": f'"{md5}"'})
                    
                yield {"Contents": contents}

        return MockPaginator(self)


def test_sample_hash():
    content = b"A" * 1000 + b"B" * 5000 + b"C" * 1000
    s3 = MockS3Client({"test.txt": content})

    size = len(content)
    # the sample hash should be the sha256 of the first 4096 bytes and the last 4096 bytes
    # Here size=7000, sample_bytes=4096. 4096 > 7000/2, so the ranges overlap, which is fine in the code
    h1 = sample_hash(s3, "bucket", "test.txt", size, 4096)
    
    # Let's manually compute what it should be
    m = hashlib.sha256()
    m.update(content[:4096])
    m.update(content[size - 4096 :])
    assert h1 == m.hexdigest()

    # if sample_bytes is larger than or equal to the file size, it only reads the head (which is the whole file)
    h2 = sample_hash(s3, "bucket", "test.txt", size, 10000)
    m2 = hashlib.sha256()
    m2.update(content)
    assert h2 == m2.hexdigest()


def test_full_hash():
    content = b"hello world"
    s3 = MockS3Client({"test.txt": content})
    h = full_hash(s3, "bucket", "test.txt")
    
    m = hashlib.sha256()
    m.update(content)
    assert h == m.hexdigest()


def test_find_duplicates_for_bucket_simple(monkeypatch):
    objects = {
        "file1.txt": b"content A",
        "file2.txt": b"content A", # exact duplicate
        "file3.txt": b"content B",
        "file4.txt": b"content C", 
    }
    s3 = MockS3Client(objects)
    
    res = find_duplicates_for_bucket(s3, "bucket", None, 2)
    duplicates = res.get("duplicates", [])
    assert len(duplicates) == 1
    assert {item["key"] for item in duplicates[0]} == {"file1.txt", "file2.txt"}
    assert res.get("ambiguous") == []


def test_find_duplicates_for_bucket_multipart_etag(monkeypatch):
    # What if ETags are multipart (not MD5) but the files are identical?
    objects = {
        "big1.bin": b"x" * 10000,
        "big2.bin": b"x" * 10000,
    }
    s3 = MockS3Client(objects)
    
    # Overwrite the paginator to return multipart ETags
    class MockPaginatorMultipart:
        def paginate(self, Bucket, Prefix=None):
            yield {
                "Contents": [
                    {"Key": "big1.bin", "Size": 10000, "ETag": '"fake-1"'},
                    {"Key": "big2.bin", "Size": 10000, "ETag": '"fake-2"'},
                ]
            }
            
    monkeypatch.setattr(s3, "get_paginator", lambda op: MockPaginatorMultipart())
    
    res = find_duplicates_for_bucket(s3, "bucket", None, 2)
    duplicates = res.get("duplicates", [])
    assert len(duplicates) == 1
    assert {item["key"] for item in duplicates[0]} == {"big1.bin", "big2.bin"}


def test_find_duplicates_for_bucket_dry_run_ambiguous(monkeypatch):
    objects = {
        "big1.bin": b"x" * 10000,
        "big2.bin": b"y" * 10000, # same size, different content
    }
    s3 = MockS3Client(objects)
    
    class MockPaginatorMultipart:
        def paginate(self, Bucket, Prefix=None):
            yield {
                "Contents": [
                    {"Key": "big1.bin", "Size": 10000, "ETag": '"md5-multipart-1"'},
                    {"Key": "big2.bin", "Size": 10000, "ETag": '"md5-multipart-2"'},
                ]
            }
            
    monkeypatch.setattr(s3, "get_paginator", lambda op: MockPaginatorMultipart())
    
    res = find_duplicates_for_bucket(s3, "bucket", None, 2, dry_run=True)
    assert len(res.get("duplicates", [])) == 0
    
    ambiguous = res.get("ambiguous", [])
    assert len(ambiguous) == 1
    assert {item["key"] for item in ambiguous[0]} == {"big1.bin", "big2.bin"}

def test_find_duplicates_for_bucket_thresholds_in_kb(monkeypatch):
    objects = {
        "small1.txt": b"123",                    # 3 bytes
        "small2.txt": b"123",                    # 3 bytes
        "large1.bin": b"x" * (2 * 1024 * 1024),  # 2 MB (~2048 KB)
        "large2.bin": b"x" * (2 * 1024 * 1024),  # 2 MB
        "giant1.bin": b"y" * (5 * 1024 * 1024),  # 5 MB (~5120 KB)
        "giant2.bin": b"y" * (5 * 1024 * 1024),  # 5 MB
    }
    s3 = MockS3Client(objects)
    
    # 1. Without thresholds, all duplicates should be found (3 groups)
    res_all = find_duplicates_for_bucket(s3, "bucket", None, 2, dry_run=True)
    assert len(res_all.get("duplicates", [])) == 3
    
    # 2. With max_kb equivalent to 3 MB (3072 KB), the 5 MB files should be skipped,
    # returning only the 2 MB and 3‑byte groups (2 groups total).
    res_3mb = find_duplicates_for_bucket(
        s3,
        "bucket",
        None,
        2,
        dry_run=True,
        max_kb=3 * 1024,
    )
    duplicates_3mb = res_3mb.get("duplicates", [])
    assert len(duplicates_3mb) == 2
    all_keys = [item["key"] for group in duplicates_3mb for item in group]
    assert "giant1.bin" not in all_keys
    assert "giant2.bin" not in all_keys
    
    # 3. A very small threshold (1024 KB = 1 MB) should only include the tiny
    # 3‑byte pair.
    res_1mb = find_duplicates_for_bucket(
        s3,
        "bucket",
        None,
        2,
        dry_run=True,
        max_kb=1024,
    )
    duplicates_1mb = res_1mb.get("duplicates", [])
    assert len(duplicates_1mb) == 1
    assert {item["key"] for item in duplicates_1mb[0]} == {"small1.txt", "small2.txt"}


def test_cli_no_output_arg(monkeypatch, capsys):
    """The standalone CLI should no longer accept `--output`.

    Passing it results in a SystemExit from argparse.
    """
    import sys
    monkeypatch.setattr(sys, "argv", ["s3_duplicate_finder.py", "--output", "foo"])
    from s3_duplicate_finder import main
    with pytest.raises(SystemExit):
        main()


def test_cli_prints_json(monkeypatch, capsys):
    """When invoked with a dummy S3 client, the CLI writes results to stdout."""
    # stub bucket listing and duplicate finder
    class DummyS3:
        def list_buckets(self):
            return {"Buckets": [{"Name": "b"}]}
    monkeypatch.setattr("s3_duplicate_finder.make_s3_client", lambda p, r: DummyS3())
    monkeypatch.setattr("s3_duplicate_finder.find_duplicates_for_bucket", lambda s3, b, pre, con, **kw: {"duplicates": [[{"key": "k", "size": 1}]], "ambiguous": []})
    import sys
    monkeypatch.setattr(sys, "argv", ["s3_duplicate_finder.py", "--buckets", "b"])
    from s3_duplicate_finder import main
    main()
    captured = capsys.readouterr()
    assert "b" in captured.out
    assert "k" in captured.out
