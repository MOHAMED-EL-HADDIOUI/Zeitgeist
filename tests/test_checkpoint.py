"""Checkpoint store: persistence round-trip, GDELT batch ts, RSS bounded link ring."""

from __future__ import annotations

from datetime import datetime

from zeitgeist.checkpoint import (
    MAX_SEEN_LINKS,
    CheckpointStore,
    GdeltCheckpoint,
    RedditCheckpoint,
    RssCheckpoint,
)


def test_gdelt_round_trip(tmp_path):
    cp = GdeltCheckpoint(CheckpointStore(tmp_path))
    assert cp.last_batch() is None
    cp.set_last_batch(datetime(2026, 8, 18, 0, 15))
    assert cp.last_batch() == datetime(2026, 8, 18, 0, 15)
    # a fresh instance sees the persisted state
    assert GdeltCheckpoint(CheckpointStore(tmp_path)).last_batch() == datetime(2026, 8, 18, 0, 15)


def test_store_overwrite_leaves_no_tmp_file(tmp_path):
    store = CheckpointStore(tmp_path)
    store.save("gdelt", {"last_batch": "20260818000000"})
    store.save("gdelt", {"last_batch": "20260818001500"})
    assert store.load("gdelt") == {"last_batch": "20260818001500"}
    assert not (tmp_path / "gdelt.tmp").exists()


def test_rss_seen_round_trip(tmp_path):
    cp = RssCheckpoint(CheckpointStore(tmp_path))
    assert cp.seen() == set()
    cp.add({"aaa", "bbb"})
    assert cp.seen() == {"aaa", "bbb"}
    cp.add({"bbb", "ccc"})  # no duplicates after merge
    assert cp.seen() == {"aaa", "bbb", "ccc"}


def test_rss_ring_is_bounded(tmp_path):
    cp = RssCheckpoint(CheckpointStore(tmp_path))
    hashes = {f"h{i:05d}" for i in range(MAX_SEEN_LINKS + 5)}
    cp.add(hashes)
    seen = cp.seen()
    assert len(seen) == MAX_SEEN_LINKS
    # oldest entries (lexicographically first - add() sorts) were evicted
    assert "h00000" not in seen
    assert f"h{MAX_SEEN_LINKS + 4:05d}" in seen


def test_link_hash_is_stable_and_distinct():
    assert RssCheckpoint.link_hash("https://x/a") == RssCheckpoint.link_hash("https://x/a")
    assert RssCheckpoint.link_hash("https://x/a") != RssCheckpoint.link_hash("https://x/b")


def test_reddit_checkpoint_is_isolated_from_rss(tmp_path):
    """Regression: cmd_ingest used to hand both ingesters the same
    RssCheckpoint, so reddit link hashes evicted rss dedupe history on
    overflow. Each source must own its own checkpoint file."""
    rss = RssCheckpoint(CheckpointStore(tmp_path))
    reddit = RedditCheckpoint(CheckpointStore(tmp_path))

    reddit.add({"reddit_hash_1"})
    assert rss.seen() == set()  # reddit writes never leak into the rss ring
    assert not (tmp_path / "rss.json").exists()

    rss.add({"rss_hash_1"})
    assert reddit.seen() == {"reddit_hash_1"}
    assert (tmp_path / "rss.json").exists() and (tmp_path / "reddit.json").exists()

    # and each round-trips through its own file
    assert RedditCheckpoint(CheckpointStore(tmp_path)).seen() == {"reddit_hash_1"}
