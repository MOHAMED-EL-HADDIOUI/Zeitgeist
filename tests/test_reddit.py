"""Reddit ingestion: author pseudonymization + the full run() path against a
fake praw module (no network, no real OAuth). The contract round-trip itself
lives in test_contracts.py; this covers the ingester that feeds it."""

from __future__ import annotations

import sys
import types
from datetime import UTC, datetime
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq

from zeitgeist.checkpoint import CheckpointStore, RedditCheckpoint
from zeitgeist.lake import LocalFSWriter
from zeitgeist.reddit import pseudonymize, run


def _fake_praw(monkeypatch, posts):
    """Stand-in for praw: Reddit(...).subreddit(name).new(limit) yields posts."""
    praw = types.ModuleType("praw")

    class _Subreddit:
        def __init__(self, name):
            self._name = name

        def new(self, limit=None):
            return list(posts[: limit or None])

    class _Reddit:
        def __init__(self, **kwargs):
            assert kwargs.get("client_id") and kwargs.get("client_secret"), "OAuth required"

        def subreddit(self, name):
            return _Subreddit(name)

    praw.Reddit = _Reddit
    monkeypatch.setitem(sys.modules, "praw", praw)
    monkeypatch.setenv("REDDIT_CLIENT_ID", "test-id")
    monkeypatch.setenv("REDDIT_CLIENT_SECRET", "test-secret")


def _post(i: int, author="visible_user"):
    return SimpleNamespace(
        id=f"abc{i}",
        title=f"Post {i}",
        selftext="",
        author=author,
        created_utc=datetime(2026, 8, 18, 1, i, tzinfo=UTC).timestamp(),
        score=i,
        num_comments=i,
        permalink=f"/r/worldnews/comments/abc{i}/",
    )


def _settings(enabled=True, pseudonymize_authors=True):
    return SimpleNamespace(
        sources=SimpleNamespace(
            reddit_enabled=enabled,
            reddit_subreddits=("worldnews",),
            reddit_limit_per_subreddit=10,
            reddit_pseudonymize_authors=pseudonymize_authors,
        )
    )


def test_pseudonymize_is_stable_and_non_reversible():
    h1, h2 = pseudonymize("someuser"), pseudonymize("someuser")
    assert h1 == h2 and len(h1) == 16 and h1 != "someuser"
    assert pseudonymize("a") != pseudonymize("b")


def test_run_disabled_by_default_lands_nothing(tmp_path):
    writer = LocalFSWriter(tmp_path)
    cp = RedditCheckpoint(CheckpointStore(tmp_path / "cp"))
    assert run(writer, cp, _settings(enabled=False)) == 0


def test_run_pseudonymizes_authors_and_dedupes(tmp_path, monkeypatch):
    _fake_praw(monkeypatch, [_post(1), _post(2)])
    writer = LocalFSWriter(tmp_path)
    cp = RedditCheckpoint(CheckpointStore(tmp_path / "cp"))

    n = run(writer, cp, _settings(), session=None)
    assert n == 2
    parts = list((tmp_path / "bronze" / "reddit").rglob("*.parquet"))
    table = pa.concat_tables([pq.ParquetFile(p).read() for p in parts])
    authors = table.column("author").to_pylist()
    assert all(a == pseudonymize("visible_user") for a in authors)

    # second pass: checkpoint dedupe -> nothing new
    assert run(writer, cp, _settings(), session=None) == 0


def test_run_keeps_raw_handles_when_disabled(tmp_path, monkeypatch):
    _fake_praw(monkeypatch, [_post(3)])
    writer = LocalFSWriter(tmp_path)
    cp = RedditCheckpoint(CheckpointStore(tmp_path / "cp"))

    run(writer, cp, _settings(pseudonymize_authors=False), session=None)
    parts = list((tmp_path / "bronze" / "reddit").rglob("*.parquet"))
    table = pq.ParquetFile(parts[0]).read()
    assert table.column("author").to_pylist() == ["visible_user"]
