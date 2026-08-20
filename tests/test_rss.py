"""RSS ingestion against the bbc_world.xml fixture (has one duplicated link)."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pyarrow.parquet as pq
import requests
from conftest import FakeResponse, FakeSession

from zeitgeist.checkpoint import CheckpointStore, RssCheckpoint
from zeitgeist.lake import LocalFSWriter
from zeitgeist.rss import parse_feed, run

FIXTURES = Path(__file__).parent / "fixtures"
BBC_XML = (FIXTURES / "rss/bbc_world.xml").read_bytes()

FEEDS = [{"name": "bbc_world", "url": "http://fake/bbc.xml"}]


def _settings(tmp_path):
    return SimpleNamespace(feeds_file=tmp_path / "unused_feeds.yaml")


def test_parse_feed_normalizes_times_and_keeps_all_rows():
    rows = parse_feed("bbc_world", BBC_XML, datetime(2026, 8, 17, 12, 0))
    # dedupe happens in run(), not here - all 3 entries parsed
    assert len(rows) == 3
    assert {r["link"] for r in rows} == {
        "https://www.bbc.co.uk/news/world-12345678",
        "https://www.bbc.co.uk/news/business-87654321",
    }
    # GMT pubDates -> naive UTC (calendar.timegm, independent of local timezone)
    assert rows[0]["published_utc"] == datetime(2026, 8, 17, 10, 15)
    assert rows[1]["published_utc"] == datetime(2026, 8, 17, 8, 0)
    assert rows[2]["published_utc"] == datetime(2026, 8, 17, 11, 0)
    assert rows[0]["author"] == "By Jane Doe"
    assert all(r["feed_name"] == "bbc_world" for r in rows)


def test_parse_feed_falls_back_to_now_when_entry_has_no_dates():
    payload = (
        b"<?xml version='1.0'?><rss version='2.0'><channel><title>t</title>"
        b"<item><title>a</title><link>http://x/1</link></item>"
        b"</channel></rss>"
    )
    now = datetime(2026, 8, 17, 12, 0)
    rows = parse_feed("t", payload, now)
    assert rows[0]["published_utc"] == now


def test_run_dedupes_across_runs(tmp_path):
    session = FakeSession({"http://fake/bbc.xml": FakeResponse(BBC_XML)})
    writer = LocalFSWriter(tmp_path)
    checkpoint = RssCheckpoint(CheckpointStore(tmp_path / "checkpoints"))

    first = run(writer, checkpoint, _settings(tmp_path), session=session, feeds=FEEDS)
    second = run(writer, checkpoint, _settings(tmp_path), session=session, feeds=FEEDS)

    assert first == 3
    assert second == 0
    parts = list((tmp_path / "bronze/rss").rglob("*.parquet"))
    assert len(parts) == 1
    assert pq.read_table(parts[0]).num_rows == 3


def test_one_failing_feed_does_not_kill_the_batch(tmp_path):
    feeds = [
        {"name": "dead", "url": "http://fake/dead.xml"},
        {"name": "bbc_world", "url": "http://fake/bbc.xml"},
    ]
    session = FakeSession(
        {
            # non-transient error: raised immediately, no retry delay
            "http://fake/dead.xml": requests.exceptions.InvalidURL("http://fake/dead.xml"),
            "http://fake/bbc.xml": FakeResponse(BBC_XML),
        }
    )
    writer = LocalFSWriter(tmp_path)
    checkpoint = RssCheckpoint(CheckpointStore(tmp_path / "checkpoints"))
    assert run(writer, checkpoint, _settings(tmp_path), session=session, feeds=feeds) == 3
