"""Lambda handler: one GDELT ingest cycle (grid catch-up from the checkpoint).

Environment (set by terraform/core):
  ZEITGEIST_LAKE_BACKEND=s3  ZEITGEIST_S3_BUCKET=<lake bucket>  ZEITGEIST_DATA_DIR=/tmp

Note: checkpoints land on the instance's /tmp, which does not survive cold
starts - durable (S3-backed) checkpoints are a Phase-2 item.
"""

import logging

from zeitgeist.checkpoint import CheckpointStore, GdeltCheckpoint
from zeitgeist.config import load_settings
from zeitgeist.gdelt import run as run_gdelt
from zeitgeist.lake import make_writer
from zeitgeist.observability import default_metrics, start_run

log = logging.getLogger(__name__)
log.setLevel(logging.INFO)


def handler(event, context):
    settings = load_settings()
    run_id = start_run(settings.environment)
    metrics = default_metrics(settings.environment)
    store = CheckpointStore(settings.checkpoint_dir)
    try:
        results = run_gdelt(make_writer(settings), GdeltCheckpoint(store), settings)
    except Exception:
        # Let Lambda mark this invocation failed (so EventBridge/SQS retries it);
        # the run_id ties every log line here to the failing invocation.
        log.exception("GDELT ingest failed (run_id=%s)", run_id)
        raise

    metrics.increment("gdelt.batches", len(results))
    metrics.increment("gdelt.events", sum(r.events_rows for r in results))
    metrics.increment("gdelt.gkg", sum(r.gkg_rows for r in results))
    metrics.emit()
    return {
        "batches": len(results),
        "event_rows": sum(r.events_rows for r in results),
        "gkg_rows": sum(r.gkg_rows for r in results),
    }
