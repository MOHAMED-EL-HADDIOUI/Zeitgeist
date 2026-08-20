"""Lake writer: hive partition layout, zero-row no-op, backend factory."""

from __future__ import annotations

from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq

from zeitgeist.lake import LocalFSWriter, hive_path, latest_hour_on_grid, make_writer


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
