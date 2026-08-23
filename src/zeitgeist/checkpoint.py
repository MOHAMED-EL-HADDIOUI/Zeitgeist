"""Per-source ingestion state (JSON files under {data_dir}/checkpoints).

- gdelt.json: last successfully processed batch timestamp (YYYYMMDDHHMMSS, UTC)
- rss.json: bounded ring of seen article-link hashes (dedupe across runs)
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from datetime import datetime
from pathlib import Path

log = logging.getLogger(__name__)

MAX_SEEN_LINKS = 20000


class CheckpointStore:
    def __init__(self, checkpoint_dir: str | Path):
        self.dir = Path(checkpoint_dir).expanduser()
        self.dir.mkdir(parents=True, exist_ok=True)

    def _path(self, source: str) -> Path:
        return self.dir / f"{source}.json"

    def load(self, source: str) -> dict:
        """Load a checkpoint, recovering from corruption if a .bak backup exists.

        Corruption is detected by JSONDecodeError / any exception during parse
        (excluding FileNotFoundError, which is the normal 'no checkpoint yet'
        state). If the current file is unreadable, a valid .bak from a prior
        successful save is restored atomically; otherwise we return {} (recover
        by re-ingesting) rather than crash the run.
        """
        path = self._path(source)
        if not path.exists():
            return {}
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except FileNotFoundError:
            return {}
        except Exception as exc:  # noqa: BLE001 - recovery must catch any corruption, not just JSON errors
            log.warning("checkpoint %s is corrupt (%s); attempting .bak recovery", path, exc)
            backup = path.with_suffix(".json.bak")
            if backup.exists():
                try:
                    with open(backup, encoding="utf-8") as f:
                        state = json.load(f)
                    backup.replace(path)  # restore the last-known-good state
                    log.warning("recovered checkpoint %s from backup", path)
                    return state
                except Exception as exc2:  # noqa: BLE001 - backup recovery is best-effort
                    log.error("backup also unreadable (%s); resetting checkpoint", exc2)
            else:
                log.warning("no backup for %s; resetting checkpoint", path)
            return {}

    def save(self, source: str, state: dict) -> None:
        path = self._path(source)
        tmp = path.with_suffix(".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())  # durable before rename, so a crash mid-write can't corrupt
        # keep a last-known-good copy: rename (not copy) for atomicity, then write
        # the new state over the canonical path.
        if path.exists():
            try:
                os.replace(path, path.with_suffix(".json.bak"))
            except OSError:
                pass
        tmp.replace(path)


class GdeltCheckpoint:
    KEY = "last_batch"

    def __init__(self, store: CheckpointStore):
        self.store = store

    def last_batch(self) -> datetime | None:
        raw = self.store.load("gdelt").get(self.KEY)
        if not raw:
            return None
        try:
            return datetime.strptime(raw, "%Y%m%d%H%M%S")  # noqa: DTZ007 - batch ts is UTC-naive by contract
        except (TypeError, ValueError):
            log.error("gdelt checkpoint has invalid %r; treating as absent", raw)
            return None

    def set_last_batch(self, batch: datetime) -> None:
        state = self.store.load("gdelt")
        state[self.KEY] = batch.strftime("%Y%m%d%H%M%S")
        self.store.save("gdelt", state)


class LinkSeenCheckpoint:
    """Bounded set of sha256(link) seen across runs - newest links win on overflow.

    Base class for link-hash dedupe. Subclasses MUST override SOURCE so each
    ingester owns an isolated checkpoint file: sharing one ring across sources
    lets one source's traffic evict the other's dedupe history on overflow.
    """

    KEY = "seen_links"
    SOURCE = "rss"

    def __init__(self, store: CheckpointStore):
        self.store = store

    @staticmethod
    def link_hash(url: str) -> str:
        return hashlib.sha256(url.encode("utf-8")).hexdigest()

    def seen(self) -> set[str]:
        return set(self.store.load(self.SOURCE).get(self.KEY, []))

    def add(self, hashes: set[str]) -> None:
        state = self.store.load(self.SOURCE)
        existing = state.get(self.KEY, [])
        merged = existing + [h for h in sorted(hashes) if h not in set(existing)]
        state[self.KEY] = merged[-MAX_SEEN_LINKS:]
        self.store.save(self.SOURCE, state)


class RssCheckpoint(LinkSeenCheckpoint):
    SOURCE = "rss"


class RedditCheckpoint(LinkSeenCheckpoint):
    """Isolated from RssCheckpoint: reddit.json, not the shared rss ring."""

    SOURCE = "reddit"
