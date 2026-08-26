"""Lake writer: hive partition layout, zero-row no-op, backend factory, compaction."""

from __future__ import annotations

import uuid
from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq

from zeitgeist.lake import (
    LocalFSWriter,
    compact_bronze,
    compact_partition,
    hive_path,
    latest_hour_on_grid,
    make_writer,
)
from zeitgeist.objectstore import LocalObjectStore


def _table() -> pa.Table:
    return pa.table({"a": ["x", "y"]})


def test_hive_path():
    assert (
        hive_path("gdelt_events", datetime(2026, 8, 18, 0, 0))
        == "gdelt_events/date=2026-08-18/hour=00"
    )


def test_latest_hour_on_grid_floors_to_hour():
    assert latest_hour_on_grid(datetime(2026, 8, 18, 3, 47, 22)) == datetime(2026, 8, 18, 3, 0)


def test_write_zero_rows_is_a_noop(tmp_path):
    writer = LocalFSWriter(tmp_path)
    result = writer.write("t", datetime(2026, 8, 18, 0, 0), _table().slice(0, 0))
    assert result.num_rows == 0
    assert result.path == ""
    assert list(tmp_path.iterdir()) == []


def test_write_creates_hive_partitioned_parquet(tmp_path):
    writer = LocalFSWriter(tmp_path)
    hour = datetime(2026, 8, 18, 7, 0)
    result = writer.write("generic", hour, _table())

    assert result.num_rows == 2
    part_dir = tmp_path / "bronze" / "generic" / "date=2026-08-18" / "hour=07"
    files = list(part_dir.glob("part-*.parquet"))
    assert len(files) == 1
    assert str(files[0]) == result.path
    # ParquetFile: read exactly this file, no hive partition inference
    assert pq.ParquetFile(result.path).read().to_pydict() == {"a": ["x", "y"]}


def test_make_writer_defaults_to_local(tmp_path, monkeypatch):
    monkeypatch.delenv("ZEITGEIST_LAKE_BACKEND", raising=False)

    class S:
        lake_dir = tmp_path

    writer = make_writer(S())
    assert isinstance(writer, LocalFSWriter)
    assert writer.root == tmp_path
    assert writer.layer == "bronze"


# --- compaction ------------------------------------------------------------------


def _put_part(store: LocalObjectStore, prefix: str, values: list[str]) -> None:
    """Place one parquet part directly, mimicking an ingester landing without
    going through LakeWriter.write (which would enforce the bronze contract)."""
    buf = pa.BufferOutputStream()
    pq.write_table(pa.table({"a": values}), buf)
    store.put(f"{prefix}/part-{uuid.uuid4().hex[:12]}.parquet", buf.getvalue().to_pybytes())


def _two_parts_same_hour(store) -> str:
    prefix = "bronze/gdelt_events/date=2026-08-18/hour=01"
    _put_part(store, prefix, ["r1"])
    _put_part(store, prefix, ["r2"])
    return prefix


def test_compact_partition_merges_files_and_preserves_rows(tmp_path):
    store = LocalObjectStore(tmp_path)
    prefix = _two_parts_same_hour(store)

    result = compact_partition(store, prefix)
    assert (result.files_before, result.files_after, result.rows) == (2, 1, 2)

    parts = list((tmp_path / prefix).glob("part-*.parquet"))
    assert len(parts) == 1
    # Merge order follows store.list()'s sort of randomly-named part files, not
    # insertion order, so only row preservation (not order) is guaranteed here.
    assert sorted(pq.ParquetFile(parts[0]).read().column("a").to_pylist()) == ["r1", "r2"]


def test_compact_partition_is_idempotent(tmp_path):
    store = LocalObjectStore(tmp_path)
    prefix = _two_parts_same_hour(store)

    compact_partition(store, prefix)
    again = compact_partition(store, prefix)
    assert (again.files_before, again.files_after) == (1, 1)  # no-op on single file
    assert again.rows == -1


def test_compact_bronze_scans_known_tables_only(tmp_path):
    store = LocalObjectStore(tmp_path)
    prefix = _two_parts_same_hour(store)
    # non-bronze-table dirs and stray non-parquet keys must be ignored
    LocalFSWriter(tmp_path).write("unknown", datetime(2026, 8, 18, 1, 0), pa.table({"b": ["z"]}))
    store.put("bronze/rss/date=2026-08-18/hour=01/junk.txt", b"x")

    results = compact_bronze(store)
    merged = [r for r in results if r.files_after < r.files_before]
    assert [r.partition for r in merged] == [prefix]

    parts = list((tmp_path / prefix).glob("part-*.parquet"))
    assert pq.ParquetFile(parts[0]).read().num_rows == 2
