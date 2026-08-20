"""Lambda handler: one RSS ingest pass (new articles only, deduped by link hash).

Environment (set by terraform/core):
  ZEITGEIST_LAKE_BACKEND=s3  ZEITGEIST_S3_BUCKET=<lake bucket>  ZEITGEIST_DATA_DIR=/tmp

Note: checkpoints land on the instance's /tmp, which does not survive cold
starts - durable (S3-backed) checkpoints are a Phase-2 item.
"""

import logging

from zeitgeist.checkpoint import CheckpointStore, RssCheckpoint
from zeitgeist.config import load_settings
from zeitgeist.lake import make_writer
from zeitgeist.observability import default_metrics, start_run
from zeitgeist.rss import run as run_rss

log = logging.getLogger(__name__)
log.setLevel(logging.INFO)


def handler(event, context):
    settings = load_settings()
    run_id = start_run(settings.environment)
    metrics = default_metrics(settings.environment)
    store = CheckpointStore(settings.checkpoint_dir)
    try:
        n = run_rss(make_writer(settings), RssCheckpoint(store), settings)
    except Exception:
        log.exception("RSS ingest failed (run_id=%s)", run_id)
        raise

    metrics.increment("rss.articles", n)
    metrics.emit()
    return {"new_articles": n}
