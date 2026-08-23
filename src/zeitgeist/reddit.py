"""Reddit ingestion via PRAW.

Disabled by default (config/settings.yaml: sources.reddit.enabled). Reddit has
required pre-approval for new OAuth apps since late 2025, and anonymous `.json`
endpoints stopped working in May 2026 - so there is no anonymous fallback.

Enable once the OAuth app is approved and REDDIT_CLIENT_ID / REDDIT_CLIENT_SECRET /
REDDIT_USER_AGENT are set in .env.

Author handles are pseudonymized at ingest (sha256[:16]) by default - see
docs/adr/0002-social-data-governance.md. Set
ZEITGEIST_REDDIT_PSEUDONYMIZE_AUTHORS=false only for throwaway debugging.
"""

from __future__ import annotations

import hashlib
import logging
import os
from datetime import UTC, datetime

import pyarrow as pa

from .lake import LakeWriter

log = logging.getLogger(__name__)

COLUMNS = (
    "subreddit",
    "post_id",
    "title",
    "selftext",
    "author",
    "created_utc",
    "score",
    "num_comments",
    "url",
    "ingested_at",
)


def _reddit_client():
    import praw  # deferred: praw is not needed while the source is disabled

    client_id = os.environ.get("REDDIT_CLIENT_ID")
    client_secret = os.environ.get("REDDIT_CLIENT_SECRET")
    user_agent = os.environ.get("REDDIT_USER_AGENT", "zeitgeist/0.1")
    if not client_id or not client_secret:
        raise RuntimeError(
            "Reddit enabled but REDDIT_CLIENT_ID/REDDIT_CLIENT_SECRET missing from env"
        )
    return praw.Reddit(
        client_id=client_id,
        client_secret=client_secret,
        user_agent=user_agent,
    )


def pseudonymize(handle: str) -> str:
    """Stable non-reversible stand-in for a reddit username (ADR-0002)."""
    return hashlib.sha256(handle.encode("utf-8")).hexdigest()[:16]


def run(writer: LakeWriter, checkpoint, settings, session=None) -> int:
    """Pull new posts from configured subreddits; link-hash dedupe via own store."""
    if not settings.sources.reddit_enabled:
        log.info("Reddit disabled in settings - skipping")
        return 0

    reddit = _reddit_client()
    limit = settings.sources.reddit_limit_per_subreddit
    pseudonymize_authors = getattr(settings.sources, "reddit_pseudonymize_authors", True)
    seen = checkpoint.seen()
    now = datetime.now(UTC).replace(tzinfo=None)

    rows, new_hashes = [], set()
    for subreddit_name in settings.sources.reddit_subreddits:
        subreddit = reddit.subreddit(subreddit_name)
        for post in subreddit.new(limit=limit):
            h = checkpoint.link_hash(f"reddit.com{post.permalink}")
            if h in seen:
                continue
            author = str(post.author) if post.author else ""
            rows.append(
                {
                    "subreddit": str(subreddit_name),
                    "post_id": post.id,
                    "title": post.title,
                    "selftext": post.selftext or "",
                    "author": pseudonymize(author) if (author and pseudonymize_authors) else author,
                    "created_utc": datetime.fromtimestamp(post.created_utc, tz=UTC),
                    "score": post.score,
                    "num_comments": post.num_comments,
                    "url": f"https://reddit.com{post.permalink}",
                    "ingested_at": now,
                }
            )
            new_hashes.add(h)

    if not rows:
        return 0

    schema = pa.schema(
        [
            ("subreddit", pa.string()),
            ("post_id", pa.string()),
            ("title", pa.string()),
            ("selftext", pa.string()),
            ("author", pa.string()),
            ("created_utc", pa.timestamp("us")),
            ("score", pa.int64()),
            ("num_comments", pa.int64()),
            ("url", pa.string()),
            ("ingested_at", pa.timestamp("us")),
        ]
    )
    table = pa.Table.from_pylist(rows, schema=schema)
    result = writer.write("reddit", now.replace(minute=0, second=0, microsecond=0), table)
    checkpoint.add(new_hashes)
    log.info("landed %d reddit posts -> %s", result.num_rows, result.path)
    return result.num_rows
