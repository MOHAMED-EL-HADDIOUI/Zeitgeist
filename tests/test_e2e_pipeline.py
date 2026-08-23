"""End-to-end smoke: fake ingest -> bronze parquet -> real dbt build -> GE gate.

The unit suites mock every seam separately; nothing proved the layers agree
(the reddit contract bug lived exactly there). This test wires the REAL
pipeline together against a tiny fixture: FakeSession serves one GDELT batch
(manifest md5s included, exercising the verify path) plus an RSS payload;
pyarrow lands bronze parquet; `zeitgeist dbt` builds silver/gold into a temp
DuckDB; the Great Expectations gate must pass. No network, no real GDELT.

Marked slow-ish (one dbt invocation ~15-30s) but kept in the default run on
purpose: CI parity is the point. Skip with `-k "not e2e"`.
"""

from __future__ import annotations

import hashlib
import io
import zipfile
from datetime import datetime
from types import SimpleNamespace

import duckdb
import pytest
from conftest import FakeResponse, FakeSession

from zeitgeist.checkpoint import CheckpointStore, GdeltCheckpoint, RssCheckpoint
from zeitgeist.cli import cmd_dbt
from zeitgeist.config import load_settings
from zeitgeist.gdelt import EVENT_COLUMNS, GDELT_V2_BASE, LASTUPDATE_URL
from zeitgeist.gdelt import run as run_gdelt
from zeitgeist.lake import LocalFSWriter
from zeitgeist.rss import run as run_rss

BATCH_TS = datetime(2026, 8, 18, 1, 0)
EXPORT_URL = f"{GDELT_V2_BASE}20260818010000.export.CSV.zip"
GKG_URL = f"{GDELT_V2_BASE}20260818010000.gkg.csv.zip"
FEED_NAME = "test-feed"


def _zip_bytes(name: str, tsv: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(name, tsv)
    return buf.getvalue()


def _export_zip() -> bytes:
    """Two events, same source domain; values chosen to satisfy silver casts,
    dbt tests, and the GE suite (quadclass in 1-4, http(s) urls, sane dates)."""
    rows = []
    for i, eid in enumerate(("111111111", "222222222")):
        row = {c: "" for c in EVENT_COLUMNS}
        row.update(
            {
                "globaleventid": eid,
                "sqldate": "20260818",
                "monthyear": "202608",
                "year": "2026",
                "isrootevent": "1",
                "eventcode": "040",
                "eventbasecode": "040",
                "eventrootcode": "040",
                "quadclass": "3",
                "goldsteinscale": "-2.0",
                "nummentions": str(5 + i),
                "numsources": "2",
                "numarticles": str(7 + i),
                "avgtone": "-1.5",
                "actiongeo_countrycode": "US",
                "dateadded": "20260818005900",
                "sourceurl": "HTTP://Example.COM/news/story-" + eid,
            }
        )
        rows.append("\t".join(row[c] for c in EVENT_COLUMNS))
    return _zip_bytes("20260818010000.export.CSV", "\n".join(rows))


def _gkg_zip() -> bytes:
    cols = [f"g{i:02d}" for i in range(1, 28)]
    return _zip_bytes("20260818010000.gkg", "\t".join(cols))


RSS_XML = (
    "<?xml version='1.0'?><rss version='2.0'><channel><title>t</title>"
    "<item><title>Story A</title>"
    "<link>https://bbc.example/world/a</link>"
    "<pubDate>Tue, 18 Aug 2026 01:00:00 GMT</pubDate></item>"
    "</channel></rss>"
)


@pytest.fixture()
def pipeline_env(tmp_path, monkeypatch):
    """Isolated data dir + lake + duckdb via env (same precedence prod uses)."""
    monkeypatch.setenv("ZEITGEIST_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("ZEITGEIST_LAKE_DIR", str(tmp_path / "lake"))
    monkeypatch.setenv("ZEITGEIST_DUCKDB_PATH", str(tmp_path / "duckdb" / "e2e.duckdb"))
    monkeypatch.setenv("ZEITGEIST_LAKE_BACKEND", "local")
    monkeypatch.setenv("ZEITGEIST_GDELT_INITIAL_BACKFILL_BATCHES", "1")
    return tmp_path


def _manifest_text(export_zip: bytes, gkg_zip: bytes) -> str:
    def line(data: bytes, url: str) -> str:
        digest = hashlib.md5(data, usedforsecurity=False).hexdigest()
        return f"{len(data)} {digest} {url}\n"

    return line(export_zip, EXPORT_URL) + line(gkg_zip, GKG_URL)


def test_e2e_ingest_dbt_quality(pipeline_env):
    export_zip, gkg_zip = _export_zip(), _gkg_zip()
    manifest = _manifest_text(export_zip, gkg_zip)
    session = FakeSession(
        {
            LASTUPDATE_URL: FakeResponse(manifest.encode("utf-8")),
            EXPORT_URL: FakeResponse(export_zip),
            GKG_URL: FakeResponse(gkg_zip),
            f"https://{FEED_NAME}.example/rss": FakeResponse(RSS_XML.encode("utf-8")),
        }
    )

    settings = load_settings()
    writer = LocalFSWriter(settings.lake_dir)
    store = CheckpointStore(settings.checkpoint_dir)

    # --- ingest -------------------------------------------------------------
    results = run_gdelt(writer, GdeltCheckpoint(store), settings, session=session)
    assert len(results) == 1
    assert results[0].events_rows == 2 and results[0].gkg_rows == 1
    n = run_rss(
        writer,
        RssCheckpoint(store),
        settings,
        session=session,
        feeds=[{"name": FEED_NAME, "url": f"https://{FEED_NAME}.example/rss"}],
    )
    assert n == 1
    # idempotent second pass lands nothing new
    assert run_gdelt(writer, GdeltCheckpoint(store), settings, session=session) == []

    # --- transform (real dbt, temp DuckDB via the env vars above) ------------
    assert cmd_dbt(SimpleNamespace(repo_root=None)) == 0

    con = duckdb.connect(str(settings.duckdb_path), read_only=True)
    try:
        assert con.sql("select count(*) from main_silver.silver_gdelt_events").fetchone()[0] == 2
        # gold event_date comes from SQLDATE (the event), not the batch time
        date, domain = con.sql(
            "select event_date, source_domain from main_gold.gold_daily_source_volume "
            "order by event_count desc limit 1"
        ).fetchone()
        assert str(date) == "2026-08-18" and domain == "example.com"
        assert con.sql(
            "select total_mentions from main_gold.gold_top_domains where domain = 'bbc.example'"
        ).fetchone()[0] == 1
    finally:
        con.close()

    # --- quality gate --------------------------------------------------------
    from quality.suite import run_quality_suites

    assert run_quality_suites(settings) == 0


def test_e2e_manifest_md5_mismatch_fails_loudly(pipeline_env):
    """Tampered latest-batch bytes must abort ingest, never land bronze."""
    export_zip, gkg_zip = _export_zip(), _gkg_zip()
    bad = bytearray(export_zip)
    bad[-1] ^= 0xFF
    manifest = _manifest_text(export_zip, gkg_zip)
    session = FakeSession(
        {
            LASTUPDATE_URL: FakeResponse(manifest.encode("utf-8")),
            EXPORT_URL: FakeResponse(bytes(bad)),
            GKG_URL: FakeResponse(gkg_zip),
        }
    )
    settings = load_settings()
    writer = LocalFSWriter(settings.lake_dir)
    checkpoint = GdeltCheckpoint(CheckpointStore(settings.checkpoint_dir))
    with pytest.raises(ValueError, match="md5"):
        run_gdelt(writer, checkpoint, settings, session=session)
    assert list((settings.lake_dir / "bronze").rglob("*.parquet")) == []
