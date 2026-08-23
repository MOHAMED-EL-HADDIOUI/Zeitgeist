"""GDELT ingestion against the real downloaded fixture (20260818000000.export.CSV.zip)."""

from __future__ import annotations

import hashlib
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest
from conftest import FakeResponse, FakeSession

from zeitgeist.checkpoint import CheckpointStore, GdeltCheckpoint
from zeitgeist.gdelt import (
    EVENT_COLUMNS,
    GDELT_V2_BASE,
    LASTUPDATE_URL,
    BatchLandResult,
    ManifestEntry,
    _read_csv_all_string,
    _unzip_single,
    _verify_md5,
    batch_url,
    grid_batches,
    land_batch,
    parse_manifest,
    run,
    verify_manifest_entry,
)
from zeitgeist.lake import LocalFSWriter

FIXTURES = Path(__file__).parent / "fixtures"
EXPORT_ZIP = FIXTURES / "gdelt/20260818000000.export.CSV.zip"


def _export_zip_bytes() -> bytes:
    return EXPORT_ZIP.read_bytes()


def test_gdelt_base_is_http():
    # the HTTPS endpoint serves a mismatched cert (verified live); integrity
    # is guaranteed by manifest md5, not TLS. See gdelt.py.
    assert GDELT_V2_BASE.startswith("http://")


def test_parse_manifest_live_format():
    text = (
        "123456 ABCDEF0123456789abcdef0123456789 "
        "http://data.gdeltproject.org/gdeltv2/20260818000000.export.CSV.zip\n"
        "654321 0123456789abcdef0123456789abcdef "
        "http://data.gdeltproject.org/gdeltv2/20260818000000.mentions.CSV.zip\n"
        "999 00112233445566778899aabbccddeeff "
        "http://data.gdeltproject.org/gdeltv2/20260818000000.gkg.csv.zip\n"
        "garbage line\n"
    )
    entries = parse_manifest(text)
    assert [e.kind for e in entries] == ["export", "mentions", "gkg"]
    assert entries[0].filename == "20260818000000.export.CSV.zip"
    assert entries[0].md5 == "abcdef0123456789abcdef0123456789"  # lowercased
    assert entries[0].size == 123456
    assert all(e.batch_ts == datetime(2026, 8, 18, 0, 0) for e in entries)


def test_batch_url_casing():
    ts = datetime(2026, 8, 18, 0, 0)
    assert batch_url("export", ts) == GDELT_V2_BASE + "20260818000000.export.CSV.zip"
    assert batch_url("gkg", ts) == GDELT_V2_BASE + "20260818000000.gkg.csv.zip"


def test_grid_batches_enumeration():
    assert grid_batches(datetime(2026, 8, 18, 0, 0), datetime(2026, 8, 18, 1, 0)) == [
        datetime(2026, 8, 18, 0, 15),
        datetime(2026, 8, 18, 0, 30),
        datetime(2026, 8, 18, 0, 45),
        datetime(2026, 8, 18, 1, 0),
    ]
    # non-grid start snaps forward to the next tick (grid ticks only)
    assert grid_batches(datetime(2026, 8, 18, 0, 7), datetime(2026, 8, 18, 0, 20)) == [
        datetime(2026, 8, 18, 0, 15)
    ]
    assert grid_batches(datetime(2026, 8, 18, 0, 0), datetime(2026, 8, 18, 0, 0)) == []


def test_read_csv_all_string_against_real_fixture():
    csv = _unzip_single(_export_zip_bytes())
    table = _read_csv_all_string(csv, EVENT_COLUMNS)
    assert table.num_columns == 61
    assert table.column_names == list(EVENT_COLUMNS)
    assert table.num_rows == 2051
    assert all(t == "string" for t in table.schema.types)  # nothing inferred as numeric
    assert table.column("globaleventid")[0].as_py() == "1318712752"


def test_read_csv_tolerates_invalid_utf8():
    """Regression (live 2026-08-23): GKG carries stray non-UTF-8 bytes in
    entity/tone fields; strict decoding failed the whole batch. A Latin-1
    byte like 0xE9 must survive parsing as U+FFFD instead of raising."""
    payload = b"1\tCaf\xe9 d'Ivoire\ttail\n"
    table = _read_csv_all_string(payload, ("c01", "c02", "c03"))
    assert table.num_rows == 1
    assert table.column("c02").to_pylist() == ["Caf\ufffd d'Ivoire"]


def test_md5_verify_pass_and_fail():
    content = _export_zip_bytes()
    good = hashlib.md5(content, usedforsecurity=False).hexdigest()
    assert _verify_md5(content, good.upper())
    assert not _verify_md5(content, "0" * 32)


def test_verify_manifest_entry_size_and_md5():
    content = _export_zip_bytes()
    md5 = hashlib.md5(content, usedforsecurity=False).hexdigest()
    entry = ManifestEntry(
        kind="export", size=len(content), md5=md5,
        url="http://x/20260818000000.export.CSV.zip",
        filename="20260818000000.export.CSV.zip",
    )
    verify_manifest_entry(entry, content)  # must not raise
    with pytest.raises(ValueError, match="size"):
        verify_manifest_entry(
            ManifestEntry(kind="export", size=len(content) + 1, md5=md5, url="u", filename="f"),
            content,
        )
    with pytest.raises(ValueError, match="md5"):
        verify_manifest_entry(
            ManifestEntry(kind="export", size=len(content), md5="0" * 32, url="u", filename="f"),
            content,
        )


def test_land_batch_real_export_fixture(tmp_path):
    ts = datetime(2026, 8, 18, 0, 0)
    url = batch_url("export", ts)
    gkg_url = batch_url("gkg", ts)
    session = FakeSession(
        {
            url: FakeResponse(_export_zip_bytes()),
            # no gkg fixture: emulate a grid-edge 404 (tolerated by land_batch)
            gkg_url: FakeResponse(status_code=404, url=gkg_url),
        }
    )
    writer = LocalFSWriter(tmp_path)
    result = land_batch(ts, writer, session=session)

    assert result.events_rows == 2051
    assert result.gkg_rows == 0
    assert result.skipped == ["gkg"]
    parts = list((tmp_path / "bronze/gdelt_events").rglob("*.parquet"))
    assert len(parts) == 1
    assert "date=2026-08-18" in str(parts[0]) and "hour=00" in str(parts[0])
    table = pq.ParquetFile(parts[0]).read()  # exact file, no partition inference
    assert table.num_rows == 2051
    assert table.num_columns == 63  # 61 event cols + batch_ts + ingested_at
    assert table.column("batch_ts")[0].as_py() == datetime(2026, 8, 18, 0, 0)


def test_run_backfill_and_idempotency(tmp_path, monkeypatch):
    monkeypatch.setattr("zeitgeist.gdelt.fetch_bytes", lambda session, url, **kw: b"")
    manifest = (
        f"100 {'a' * 32} {GDELT_V2_BASE}20260818010000.export.CSV.zip\n"
        f"100 {'b' * 32} {GDELT_V2_BASE}20260818010000.mentions.CSV.zip\n"
        f"100 {'c' * 32} {GDELT_V2_BASE}20260818010000.gkg.csv.zip\n"
    )
    monkeypatch.setattr("zeitgeist.gdelt.parse_manifest", lambda text: parse_manifest(manifest))
    landed: list[datetime] = []
    monkeypatch.setattr(
        "zeitgeist.gdelt.land_batch",
        lambda ts, writer, session=None, settings=None, **kw: landed.append(ts) or None,
    )

    checkpoint = GdeltCheckpoint(CheckpointStore(tmp_path))
    settings = SimpleNamespace(
        sources=SimpleNamespace(gdelt_initial_backfill_batches=2, gdelt_max_batches_per_run=0)
    )
    session = FakeSession({LASTUPDATE_URL: FakeResponse(manifest.encode("utf-8"))})

    run(None, checkpoint, settings, session=session)
    assert landed == [datetime(2026, 8, 18, 0, 45), datetime(2026, 8, 18, 1, 0)]
    assert checkpoint.last_batch() == datetime(2026, 8, 18, 1, 0)

    landed.clear()
    run(None, checkpoint, settings, session=session)
    assert landed == []  # nothing new since the checkpoint


def test_run_caps_backlog_oldest_first(tmp_path, monkeypatch):
    """A long-downtime backlog must drain oldest-first within max_batches_per_run,
    so the checkpoint advances in order and no grid tick is skipped."""
    monkeypatch.setattr("zeitgeist.gdelt.fetch_bytes", lambda session, url, **kw: b"")
    manifest_text = (
        f"100 {'a' * 32} {GDELT_V2_BASE}20260818040000.export.CSV.zip\n"
        f"100 {'c' * 32} {GDELT_V2_BASE}20260818040000.gkg.csv.zip\n"
    )
    monkeypatch.setattr(
        "zeitgeist.gdelt.parse_manifest", lambda text: parse_manifest(manifest_text)
    )
    monkeypatch.setattr(
        "zeitgeist.gdelt.land_batch",
        lambda ts, writer, session=None, settings=None, **kw: BatchLandResult(batch_ts=ts),
    )

    checkpoint = GdeltCheckpoint(CheckpointStore(tmp_path))
    settings = SimpleNamespace(
        sources=SimpleNamespace(gdelt_initial_backfill_batches=0, gdelt_max_batches_per_run=3)
    )
    # backlog of 16 batches (00:00 exclusive .. 04:00 inclusive), cap = 3
    session = FakeSession({LASTUPDATE_URL: FakeResponse(manifest_text.encode("utf-8"))})
    checkpoint.set_last_batch(datetime(2026, 8, 18, 0, 0))

    results = run(None, checkpoint, settings, session=session)
    assert [r.batch_ts for r in results] == [
        datetime(2026, 8, 18, 0, 15),
        datetime(2026, 8, 18, 0, 30),
        datetime(2026, 8, 18, 0, 45),
    ]
    assert checkpoint.last_batch() == datetime(2026, 8, 18, 0, 45)


def test_land_batch_verifies_manifest_entry_when_available(tmp_path):
    """The latest batch's bytes are checked against lastupdate.txt md5+size;
    a tampered download fails loudly instead of landing poisoned bronze."""
    ts = datetime(2026, 8, 18, 0, 0)
    url = batch_url("export", ts)
    content = _export_zip_bytes()
    bad_md5 = ManifestEntry(
        kind="export", size=len(content), md5="0" * 32, url=url, filename=Path(url).name
    )
    session = FakeSession({url: FakeResponse(content)})
    writer = LocalFSWriter(tmp_path)

    with pytest.raises(ValueError, match="md5"):
        land_batch(ts, writer, session=session, manifest_by_name={Path(url).name: bad_md5})
    assert list((tmp_path / "bronze").rglob("*.parquet")) == []  # nothing landed
