"""Object-store tests: local filesystem round-trip + mock-backend S3.

LocalObjectStore is exercised for real (filesystem). S3ObjectStore is tested via
the injectable `client` fake - the real boto3 SDK is never called here (no AWS).
"""

from __future__ import annotations

import pytest

from zeitgeist.objectstore import (
    LocalObjectStore,
    S3ObjectStore,
    StoreError,
    make_store,
)


def test_local_put_get_exists_roundtrip(tmp_path):
    store = LocalObjectStore(tmp_path)
    path = store.put("bronze/rss/date=2026-08-18/part-1.parquet", b"hello")
    assert path.endswith("part-1.parquet")
    assert store.exists("bronze/rss/date=2026-08-18/part-1.parquet")
    assert store.get("bronze/rss/date=2026-08-18/part-1.parquet") == b"hello"


def test_local_get_missing_raises(tmp_path):
    store = LocalObjectStore(tmp_path)
    with pytest.raises(StoreError):
        store.get("nope.parquet")


def test_local_put_creates_parent_dirs(tmp_path):
    store = LocalObjectStore(tmp_path)
    store.put("a/b/c/d.parquet", b"x")
    assert (tmp_path / "a" / "b" / "c" / "d.parquet").read_bytes() == b"x"


def test_reject_absolute_key(tmp_path):
    store = LocalObjectStore(tmp_path)
    with pytest.raises(StoreError, match="unsafe"):
        store.put("/etc/passwd", b"x")


def test_reject_path_traversal(tmp_path):
    store = LocalObjectStore(tmp_path)
    with pytest.raises(StoreError, match="unsafe"):
        store.put("../escape.parquet", b"x")


def test_reject_windows_drive_absolute_key(tmp_path):
    """Regression: pathlib's `root / key` silently discards `root` when `key`
    is itself drive-absolute on Windows (e.g. "C:/evil.txt"), so the leading
    "/"/"\\" check alone does not sandbox writes on that platform."""
    store = LocalObjectStore(tmp_path)
    with pytest.raises(StoreError, match="unsafe"):
        store.put("C:/Windows/evil.txt", b"x")
    with pytest.raises(StoreError, match="unsafe"):
        store.put("z:\\evil.txt", b"x")


def test_make_store_defaults_to_local(tmp_path):
    from types import SimpleNamespace

    settings = SimpleNamespace(lake_dir=tmp_path)
    assert isinstance(make_store(settings), LocalObjectStore)


# --- S3ObjectStore via an injected fake client (no boto3) ---


class FakeS3:
    def __init__(self):
        self.objects: dict[str, bytes] = {}
        self.calls: list[tuple[str, dict]] = []

    def put_object(self, **kw):
        self.calls.append(("put_object", kw))
        self.objects[kw["Key"]] = kw["Body"]

    def head_object(self, **kw):
        self.calls.append(("head_object", kw))
        if kw["Key"] not in self.objects:
            raise RuntimeError("not found")

    def get_object(self, **kw):
        self.calls.append(("get_object", kw))
        if kw["Key"] not in self.objects:
            raise RuntimeError("not found")
        return {"Body": _Bytes(self.objects[kw["Key"]])}


class _Bytes:
    def __init__(self, data: bytes):
        self._data = data

    def read(self) -> bytes:
        return self._data


def test_s3_put_get_exists_roundtrip():
    client = FakeS3()
    store = S3ObjectStore("bucket", endpoint_url="http://minio:9000", client=client)
    path = store.put("bronze/rss/part-1.parquet", b"hello")
    assert path == "s3://bucket/bronze/rss/part-1.parquet"
    assert store.exists("bronze/rss/part-1.parquet")
    assert store.get("bronze/rss/part-1.parquet") == b"hello"
    assert client.calls[0] == ("put_object", {
        "Bucket": "bucket", "Key": "bronze/rss/part-1.parquet",
        "Body": b"hello", "ContentType": "application/octet-stream",
    })


def test_s3_get_missing_wraps_in_storeerror():
    store = S3ObjectStore("bucket", client=FakeS3())
    with pytest.raises(StoreError):
        store.get("missing.parquet")


def test_s3_exists_missing_is_false():
    store = S3ObjectStore("bucket", client=FakeS3())
    assert store.exists("missing.parquet") is False
