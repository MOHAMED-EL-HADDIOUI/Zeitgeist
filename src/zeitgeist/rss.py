"""Public RSS ingestion: feedparser pull, UTC normalization, link-hash dedupe.

Dedupes against a bounded ring of seen link hashes (checkpoint.py) - idempotent
across runs without storing article bodies.
"""

from __future__ import annotations

import calendar
import logging
from datetime import UTC, datetime

import feedparser
import pyarrow as pa
import yaml

from .http import fetch_bytes, make_session

log = logging.getLogger(__name__)

# bronze schema: all feed-level noise normalized away at silver
RSS_COLUMNS = (
    "feed_name",
    "link",
    "title",
    "summary",
    "published_utc",  # naive UTC timestamp (Athena/Iceberg have no timestamptz)
    "author",
    "ingested_at",
)


def load_feeds(feeds_file) -> list[dict]:
    with open(feeds_file, encoding="utf-8") as f:
        return yaml.safe_load(f)["feeds"]


def _parse_published(entry: feedparser.FeedParserDict) -> datetime | None:
    """Entry time -> naive UTC; fall back to feed-level published, else None.

    feedparser normalizes *_parsed to UTC struct_time, so calendar.timegm
    (not time.mktime, which assumes local time) is the correct converter.
    """
    for attr in ("published_parsed", "updated_parsed"):
        t = entry.get(attr)
        if t:
            return datetime.fromtimestamp(calendar.timegm(t), tz=UTC).replace(
                tzinfo=None
            )
    return None


def parse_feed(name: str, content: bytes, now: datetime) -> list[dict]:
    """Parse one feed payload into normalized rows (dedupe happens at the caller)."""
    parsed = feedparser.parse(content)
    if parsed.bozo and not parsed.entries:
        log.warning("feed %s: parse failed (%s)", name, parsed.get("bozo_exception"))
        return []
    feed_published = None
    if parsed.feed.get("published_parsed"):
        feed_published = datetime.fromtimestamp(
            calendar.timegm(parsed.feed.published_parsed), tz=UTC
        ).replace(tzinfo=None)

    rows = []
    for entry in parsed.entries:
        published = _parse_published(entry) or feed_published or now
        rows.append(
            {
                "feed_name": name,
                "link": (entry.get("link") or "").strip(),
                "title": entry.get("title", ""),
                "summary": entry.get("summary", ""),
                "published_utc": published,
                "author": entry.get("author", ""),
                "ingested_at": now,
            }
        )
    return [r for r in rows if r["link"]]


def run(writer, checkpoint, settings, session=None, feeds: list[dict] | None = None) -> int:
    """Fetch enabled feeds, dedupe by link hash, land new articles. Returns new count."""
    session = session or make_session()
    feeds = feeds or load_feeds(settings.feeds_file)
    seen = checkpoint.seen()
    now = datetime.now(UTC).replace(tzinfo=None)

    new_rows: list[dict] = []
    new_hashes: set[str] = set()
    for feed in feeds:
        name, url = feed["name"], feed["url"]
        try:
            content = fetch_bytes(session, url, settings=settings)
        except Exception as exc:  # noqa: BLE001 - one dead feed must not kill the batch
            log.warning("feed %s failed: %s", name, exc)
            continue
        rows = parse_feed(name, content, now)
        fresh = [r for r in rows if checkpoint.link_hash(r["link"]) not in seen]
        new_hashes.update(checkpoint.link_hash(r["link"]) for r in fresh)
        log.info("feed %s: %d entries, %d new", name, len(rows), len(fresh))
        new_rows.extend(fresh)

    if not new_rows:
        log.info("RSS: nothing new")
        return 0

    table = pa.Table.from_pylist(new_rows, schema=_schema())
    hour = now.replace(minute=0, second=0, microsecond=0)
    result = writer.write("rss", hour, table)
    checkpoint.add(new_hashes)
    log.info("landed %d RSS articles -> %s", result.num_rows, result.path)
    return result.num_rows


def _schema() -> pa.Schema:
    return pa.schema(
        [
            ("feed_name", pa.string()),
            ("link", pa.string()),
            ("title", pa.string()),
            ("summary", pa.string()),
            ("published_utc", pa.timestamp("us")),
            ("author", pa.string()),
            ("ingested_at", pa.timestamp("us")),
        ]
    )
