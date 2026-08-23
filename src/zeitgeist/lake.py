"""Lake storage abstraction: hive-partitioned parquet, swappable backend.

LocalFSWriter is the working default; S3Writer is a typed stub (its endpoint_url
override will support MinIO/localstack, then real AWS) - unexecuted until the
cloud phase, by design.

Partition layout: {layer}/{table}/date=YYYY-MM-DD/hour=HH/part-*.parquet
All timestamps written UTC-naive (Athena/Iceberg have no timestamptz).

Compaction (compact_bronze): ingest lands one small file per source per 15-min
grid tick; compaction merges each partition hour into a single parquet. It
writes the merged file FIRST and only then deletes the originals, so a crash
mid-compaction leaves duplicates (harmless, re-compactable) - never missing data.
"""

from __future__ import annotations

import io
import logging
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .contracts import validate_bronze_table
from .objectstore import LocalObjectStore, ObjectStore, S3ObjectStore

log = logging.getLogger(__name__)


def latest_hour_on_grid(now: datetime | None = None) -> datetime:
    """Current UTC time floored to the hour (UTC-naive)."""
    now = now or datetime.now(UTC)
    return now.replace(minute=0, second=0, microsecond=0, tzinfo=None)


def hive_path(table: str, partition_hour: datetime) -> str:
    """Hive-style partition prefix from a UTC-naive hour: table/date=YYYY-MM-DD/hour=HH."""
    return f"{table}/date={partition_hour.date().isoformat()}/hour={partition_hour.hour:02d}"


@dataclass(frozen=True)
class WriteResult:
    path: str
    num_rows: int


class LakeWriter(ABC):
    layer: str

    @abstractmethod
    def write(self, table: str, partition_hour: datetime, data: pa.Table) -> WriteResult:
        """Write `data` into {layer}/{table}/date=.../hour=... as one parquet file."""


class LocalFSWriter(LakeWriter):
    def __init__(self, root: str | Path, layer: str = "bronze", *, store=None):
        self.root = Path(root).expanduser()
        self.layer = layer
        self._store = store or LocalObjectStore(self.root)

    def write(self, table: str, partition_hour: datetime, data: pa.Table) -> WriteResult:
        if data.num_rows == 0:
            return WriteResult(path="", num_rows=0)
        validate_bronze_table(table, data)  # loud failure on schema/type/null drift
        key = f"{self.layer}/{hive_path(table, partition_hour)}/part-{uuid.uuid4().hex[:12]}.parquet"
        buf = io.BytesIO()
        pq.write_table(data, buf, compression="zstd")
        path = self._store.put(key, buf.getvalue())
        return WriteResult(path=path, num_rows=data.num_rows)


class S3Writer(LakeWriter):
    """boto3-backed writer; `endpoint_url` set => MinIO/localstack, empty => real AWS."""

    def __init__(
        self,
        bucket: str,
        layer: str = "bronze",
        endpoint_url: str | None = None,
        region: str = "us-east-1",
        *,
        store=None,
    ):
        self.bucket = bucket
        self.layer = layer
        self.endpoint_url = endpoint_url
        self.region = region
        self._store = store or S3ObjectStore(
            bucket, endpoint_url=endpoint_url, region=region
        )

    def write(self, table: str, partition_hour: datetime, data: pa.Table) -> WriteResult:
        if data.num_rows == 0:
            return WriteResult(path="", num_rows=0)
        validate_bronze_table(table, data)  # loud failure on schema/type/null drift
        key = f"{self.layer}/{hive_path(table, partition_hour)}/part-{uuid.uuid4().hex[:12]}.parquet"
        buf = io.BytesIO()
        pq.write_table(data, buf, compression="zstd")
        path = self._store.put(key, buf.getvalue())
        return WriteResult(path=path, num_rows=data.num_rows)


def make_writer(settings) -> LakeWriter:
    """Factory: Settings.lake_backend selects the backend. Only `local` is exercised."""
    # Backward-compatible fallback: bare objects carrying only `lake_dir` (tests,
    # SimpleNamespace) still resolve to a LocalFSWriter.
    backend = getattr(settings, "lake_backend", "local")
    if backend == "s3":
        aws = settings.aws
        return S3Writer(
            bucket=aws.s3_bucket,
            layer="bronze",
            endpoint_url=aws.s3_endpoint_url,
            region=aws.region,
        )
    return LocalFSWriter(settings.lake_dir, layer="bronze")


# --- compaction ------------------------------------------------------------------

BRONZE_TABLES = ("gdelt_events", "gkg", "rss", "reddit")


@dataclass(frozen=True)
class CompactionResult:
    table: str
    partition: str  # hive prefix, e.g. gdelt_events/date=2026-08-18/hour=00
    files_before: int
    files_after: int
    rows: int  # -1 when no merge was needed


def _partition_of(key: str, layer: str, table: str) -> str | None:
    """The date=/hour= partition prefix of a parquet key under {layer}/{table}/."""
    head = f"{layer}/{table}/"
    if not key.startswith(head) or not key.endswith(".parquet"):
        return None
    rest = key[len(head):]
    if "/part-" not in rest:
        return None
    return head + rest.rsplit("/part-", 1)[0]


def compact_partition(store: ObjectStore, partition_prefix: str) -> CompactionResult:
    """Merge every parquet in one partition hour into a single file.

    Write-then-delete ordering guarantees the merged copy exists before any
    original is removed; an interrupted run leaves duplicate rows that the
    next pass folds in (bronze is append-only and silver dedupes).
    """
    keys = [k for k in store.list(partition_prefix) if k.endswith(".parquet")]
    _layer, table = partition_prefix.split("/", 1)
    if len(keys) <= 1:
        return CompactionResult(table, partition_prefix, len(keys), len(keys), -1)

    merged = pa.concat_tables([pq.read_table(io.BytesIO(store.get(k))) for k in keys])
    buf = io.BytesIO()
    pq.write_table(merged, buf, compression="zstd")
    new_key = f"{partition_prefix}/part-{uuid.uuid4().hex[:12]}.parquet"
    store.put(new_key, buf.getvalue())

    for old_key in keys:
        store.delete(old_key)

    log.info(
        "compacted %s: %d files -> 1 (%d rows)", partition_prefix, len(keys), merged.num_rows
    )
    return CompactionResult(table, partition_prefix, len(keys), 1, merged.num_rows)


def compact_bronze(store: ObjectStore, tables: tuple[str, ...] = BRONZE_TABLES) -> list[CompactionResult]:
    """Compact every multi-file partition across the bronze tables."""
    results = []
    for table in tables:
        prefixes = {
            p
            for key in store.list(f"bronze/{table}/")
            if (p := _partition_of(key, "bronze", table)) is not None
        }
        for prefix in sorted(prefixes):
            results.append(compact_partition(store, prefix))
    return results
