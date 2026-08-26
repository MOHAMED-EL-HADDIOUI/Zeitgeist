"""ObjectStore abstraction: byte-level put/get/list with an explicit key namespace.

Local (filesystem) and S3 backends share one interface so LakeWriter can be
backend-agnostic. Local is fully implemented; S3 uses the real boto3 SDK but is
never exercised here (no credentials) - exercised by mock-based tests only.

Safety invariants (both backends):
- keys are validated against path traversal before any write (no `..` segments,
  no absolute paths).
- writes are atomic: bytes are staged to a temp location then renamed into place;
  a crash mid-write can never leave a half-written artifact.
"""

from __future__ import annotations

import os
import re
import uuid
from abc import ABC, abstractmethod
from pathlib import Path

# Matches a Windows drive-absolute path (e.g. "C:/foo", "c:\\foo"). Needed
# because pathlib silently DISCARDS the left operand of `root / key` when
# `key` is itself absolute (drive-rooted) on Windows - the leading "/"/"\\"
# check below does not catch this form, so without this check a key like
# "C:/Windows/evil.txt" would resolve outside `root` entirely.
_WINDOWS_DRIVE_RE = re.compile(r"^[a-zA-Z]:")


class StoreError(Exception):
    """Raised for invalid keys or failed operations."""


class ObjectStore(ABC):
    @abstractmethod
    def put(self, key: str, data: bytes, content_type: str | None = None) -> str:
        """Write `data` to `key`, returning the canonical location. Raises StoreError."""

    @abstractmethod
    def exists(self, key: str) -> bool:
        """True if `key` is present."""

    @abstractmethod
    def get(self, key: str) -> bytes:
        """Read `key`; raises StoreError if absent."""

    @abstractmethod
    def list(self, prefix: str) -> list[str]:
        """All keys under `prefix`, in stable order."""

    @abstractmethod
    def delete(self, key: str) -> None:
        """Remove `key`; absent keys are a no-op (idempotent)."""

    @staticmethod
    def _validate_key(key: str) -> None:
        if not key:
            raise StoreError("empty object key")
        # Reject traversal + absolute paths (POSIX and Windows drive-absolute);
        # allow a single leading segment only.
        if (
            key.startswith(("/", "\\"))
            or _WINDOWS_DRIVE_RE.match(key)
            or ".." in Path(key).parts
        ):
            raise StoreError(f"unsafe object key: {key!r}")


class LocalObjectStore(ObjectStore):
    """Filesystem backend rooted at a single directory."""

    def __init__(self, root: str | Path):
        self.root = Path(root).expanduser()

    def _abspath(self, key: str) -> Path:
        self._validate_key(key)
        return self.root / key

    def put(self, key: str, data: bytes, content_type: str | None = None) -> str:
        path = self._abspath(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex[:8]}.tmp")
        try:
            tmp.write_bytes(data)
            os.replace(tmp, path)  # atomic on the same filesystem
        finally:
            if tmp.exists():
                tmp.unlink()
        return str(path)

    def exists(self, key: str) -> bool:
        return self._abspath(key).exists()

    def get(self, key: str) -> bytes:
        path = self._abspath(key)
        if not path.exists():
            raise StoreError(f"object not found: {key}")
        return path.read_bytes()

    def list(self, prefix: str) -> list[str]:
        self._validate_key(prefix)
        base = self.root / prefix
        if not base.exists():
            return []
        return sorted(
            p.relative_to(self.root).as_posix()
            for p in base.rglob("*")
            if p.is_file() and not p.name.startswith(".")
        )

    def delete(self, key: str) -> None:
        self._validate_key(key)
        path = self._abspath(key)
        path.unlink(missing_ok=True)


class S3ObjectStore(ObjectStore):
    """boto3-backed store. `endpoint_url` set => MinIO/localstack, empty => real AWS.

    The SDK calls are the real, un-mocked CloudWatch/S3 calls; they are only
    reached when credentials + a bucket are configured. Tests exercise them via a
    fake `client` injected in __init__, never with live AWS.
    """

    def __init__(self, bucket: str, endpoint_url: str | None = None, region: str = "us-east-1", *, client=None):
        self.bucket = bucket
        self.endpoint_url = endpoint_url
        self.region = region
        self._client = client

    def _s3(self):
        if self._client is not None:
            return self._client
        import boto3  # deferred: boto3 not needed for the local backend

        return boto3.client("s3", endpoint_url=self.endpoint_url, region_name=self.region)

    def put(self, key: str, data: bytes, content_type: str | None = None) -> str:
        self._validate_key(key)
        self._s3().put_object(Bucket=self.bucket, Key=key, Body=data,
                              ContentType=content_type or "application/octet-stream")
        return f"s3://{self.bucket}/{key}"

    def exists(self, key: str) -> bool:
        self._validate_key(key)
        try:
            self._s3().head_object(Bucket=self.bucket, Key=key)
            return True
        except Exception:  # noqa: BLE001 - missing key is a normal exists()=False, not an error
            return False

    def get(self, key: str) -> bytes:
        self._validate_key(key)
        try:
            obj = self._s3().get_object(Bucket=self.bucket, Key=key)
            return obj["Body"].read()
        except Exception as exc:
            raise StoreError(f"failed to read {key}: {exc}") from exc

    def list(self, prefix: str) -> list[str]:
        self._validate_key(prefix)
        paginator = self._s3().get_paginator("list_objects_v2")
        keys: list[str] = []
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            keys.extend(obj["Key"] for obj in page.get("Contents", []))
        return sorted(keys)

    def delete(self, key: str) -> None:
        self._validate_key(key)
        # Absent keys must not raise (idempotent), matching LocalObjectStore.
        try:
            self._s3().delete_object(Bucket=self.bucket, Key=key)
        except Exception:
            if not self.exists(key):
                return
            raise


def make_store(settings) -> ObjectStore:
    """Factory: settings.lake_backend selects the backend; local is the default."""
    backend = getattr(settings, "lake_backend", "local")
    if backend == "s3":
        aws = settings.aws
        return S3ObjectStore(
            bucket=aws.s3_bucket,
            endpoint_url=aws.s3_endpoint_url,
            region=aws.region,
        )
    return LocalObjectStore(settings.lake_dir)
