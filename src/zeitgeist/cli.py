"""Command-line entrypoint: zeitgeist {ingest,freshness,dbt,quality,compact,pipeline,test}.

Local-first: no `make` required on Windows; the Makefile wraps these same
commands for CI (ubuntu runner).
"""

from __future__ import annotations

import argparse
import contextlib
import logging
import os
import subprocess
import sys
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

from dotenv import load_dotenv

from .config import load_settings

log = logging.getLogger("zeitgeist")


def _setup_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        stream=sys.stdout,
    )


# --- DuckDB single-writer lock ---------------------------------------------------
#
# dbt is the only writer of zeitgeist.duckdb, but nothing stopped two local
# `dbt build`s from racing (the Airflow DAG guards this with max_active_runs=1;
# the local CLI had no equivalent). A lock file next to the database makes the
# convention machine-checked. Age-based stale detection covers crashed runs.

DEFAULT_LOCK_STALE_MINUTES = 120


@contextlib.contextmanager
def duckdb_writer_lock(duckdb_path: Path) -> Iterator[Path]:
    """Exclusive create-only lockfile; raises RuntimeError if another writer
    appears active. Override staleness with ZEITGEIST_DBT_LOCK_STALE_MINUTES."""
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    lock = duckdb_path.with_name(duckdb_path.name + ".lock")
    stale_after = float(
        os.environ.get("ZEITGEIST_DBT_LOCK_STALE_MINUTES", DEFAULT_LOCK_STALE_MINUTES)
    )
    if lock.exists():
        age_min = (time.time() - lock.stat().st_mtime) / 60
        if age_min > stale_after:
            log.warning("removing stale dbt lock (%.0f min old): %s", age_min, lock)
            lock.unlink()
        else:
            raise RuntimeError(
                f"another dbt build appears to be writing {duckdb_path} "
                f"(lock: {lock}, {age_min:.0f} min old). If you are sure no "
                "build is running, delete the lock file."
            )
    fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(f"pid={os.getpid()} acquired={datetime.now(UTC).isoformat()}\n")
    try:
        yield lock
    finally:
        lock.unlink(missing_ok=True)


def cmd_ingest(args) -> int:
    from .checkpoint import CheckpointStore, GdeltCheckpoint, RedditCheckpoint, RssCheckpoint
    from .gdelt import run as run_gdelt
    from .lake import make_writer
    from .observability import default_metrics, start_run
    from .reddit import run as run_reddit
    from .rss import run as run_rss

    settings = load_settings(Path(args.repo_root) if args.repo_root else None)
    start_run(settings.environment)
    metrics = default_metrics(settings.environment)
    store = CheckpointStore(settings.checkpoint_dir)
    writer = make_writer(settings)

    failures = 0
    if settings.sources.gdelt_enabled:
        try:
            with metrics.timer("gdelt.run"):
                results = run_gdelt(writer, GdeltCheckpoint(store), settings)
            metrics.increment("gdelt.batches", len(results))
            metrics.increment("gdelt.events", sum(r.events_rows for r in results))
            metrics.increment("gdelt.gkg", sum(r.gkg_rows for r in results))
            log.info(
                "GDELT: %d batches landed (%d event rows, %d gkg rows)",
                len(results),
                sum(r.events_rows for r in results),
                sum(r.gkg_rows for r in results),
            )
        except Exception:
            log.exception("GDELT ingest failed")
            metrics.increment("ingest.failures")
            failures += 1
    if settings.sources.rss_enabled:
        try:
            with metrics.timer("rss.run"):
                n = run_rss(writer, RssCheckpoint(store), settings)
            metrics.increment("rss.articles", n)
            log.info("RSS: %d new articles", n)
        except Exception:
            log.exception("RSS ingest failed")
            metrics.increment("ingest.failures")
            failures += 1
    try:
        n = run_reddit(writer, RedditCheckpoint(store), settings)  # gated off by default
        if n:
            metrics.increment("reddit.posts", n)
            log.info("Reddit: %d new posts", n)
    except Exception:
        log.exception("Reddit ingest failed")
        metrics.increment("ingest.failures")
        failures += 1

    metrics.gauge("ingest.exit_code", 1 if failures else 0)
    metrics.emit()
    return 1 if failures else 0


def cmd_quality(args) -> int:
    """Run the Great Expectations suite over silver parquet (local-only)."""
    from .config import REPO_ROOT

    settings = load_settings(Path(args.repo_root) if args.repo_root else None)
    # `quality` is a repo-root package; the console-script sys.path lacks it.
    repo_root = str(Path(args.repo_root).resolve()) if args.repo_root else str(REPO_ROOT)
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    from quality import run_quality_suites

    return run_quality_suites(settings)


def _run_dbt(settings, dbt_args: list[str]) -> int:
    """Invoke dbt's click entrypoint in-process (dbt-core has no __main__).

    dbt/profiles.yml and dbt/models/sources.yml resolve their paths via
    `env_var('ZEITGEIST_DUCKDB_PATH'/'ZEITGEIST_LAKE_DIR', <fallback>)`. Those
    fallbacks only exist for someone invoking `dbt` directly outside this CLI;
    when run through `zeitgeist dbt`/`zeitgeist freshness`, the subprocess env
    is always given the *same* paths `settings` already resolved (env > yaml >
    default - see config.py), so dbt can never silently disagree with the
    writer lock or the rest of the pipeline about which files it is touching.
    """
    cmd = [
        sys.executable,
        "-c",
        "import sys; from dbt.cli.main import cli; sys.argv = ['dbt'] + sys.argv[1:]; cli()",
        *dbt_args,
        "--profiles-dir",
        str(settings.dbt_dir),
        "--project-dir",
        str(settings.dbt_dir),
        "--target",
        "duckdb",
    ]
    env = {
        **os.environ,
        "ZEITGEIST_DUCKDB_PATH": str(settings.duckdb_path),
        "ZEITGEIST_LAKE_DIR": str(settings.lake_dir),
    }
    return subprocess.call(cmd, env=env)


def cmd_dbt(args) -> int:
    """dbt build against the duckdb target (local) - see dbt/profiles.yml."""
    settings = load_settings(Path(args.repo_root) if args.repo_root else None)
    with duckdb_writer_lock(settings.duckdb_path):
        log.info("running dbt build (profiles-dir=%s)", settings.dbt_dir)
        return _run_dbt(settings, ["build"])


def cmd_freshness(args) -> int:
    """dbt source freshness: non-zero when a bronze source breaches error_after."""
    settings = load_settings(Path(args.repo_root) if args.repo_root else None)
    log.info("checking source freshness (profiles-dir=%s)", settings.dbt_dir)
    # Read-only over the bronze parquet globs - no writer lock needed.
    return _run_dbt(settings, ["source", "freshness"])


def cmd_pipeline(args) -> int:
    """End-to-end run: ingest -> source freshness -> dbt build -> quality gate.

    Each stage reuses the single command, so `pipeline` is a convenience over the
    same primitive that a Step Functions / EventBridge schedule will call in the cloud.
    """
    from .observability import start_run

    settings = load_settings(Path(args.repo_root) if args.repo_root else None)
    run_id = start_run(settings.environment)
    stages = [
        ("ingest", cmd_ingest),
        ("freshness", cmd_freshness),
        ("dbt", cmd_dbt),
        ("quality", cmd_quality),
    ]
    for name, fn in stages:
        rc = fn(args)
        if rc != 0:
            log.error("pipeline aborted at stage %s (run_id=%s)", name, run_id)
            return rc
    log.info("pipeline complete (run_id=%s)", run_id)
    return 0


def cmd_test(args) -> int:
    return subprocess.call([sys.executable, "-m", "pytest", *args.pytest_args])


def cmd_compact(args) -> int:
    """Coalesce small bronze parquet files (one per 15-min batch) per partition.

    Maintenance, not part of the pipeline: run after heavy ingest days or on a
    daily schedule. Read for dbt (parquet globs), invisible to silver dedupe.
    """
    from .lake import compact_bronze
    from .objectstore import make_store

    settings = load_settings(Path(args.repo_root) if args.repo_root else None)
    store = make_store(settings)
    results = compact_bronze(store)
    merged = [r for r in results if r.files_after < r.files_before]
    log.info(
        "compaction: %d partitions scanned, %d merged (%d files removed)",
        len(results), len(merged), sum(r.files_before - r.files_after for r in merged),
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    load_dotenv()  # repo .env; .env.example documents the variables
    parser = argparse.ArgumentParser(prog="zeitgeist")
    parser.add_argument("--repo-root", default=None, help="repo root (default: package location)")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("ingest", help="run enabled ingesters once")
    sub.add_parser("quality", help="run Great Expectations suites")
    sub.add_parser("dbt", help="dbt build on the duckdb target")
    sub.add_parser("freshness", help="dbt source freshness over bronze")
    sub.add_parser("compact", help="merge small bronze parquet files per partition hour")
    sub.add_parser("pipeline", help="ingest -> freshness -> dbt build -> quality in one command")
    p_test = sub.add_parser("test", help="pytest wrapper")
    p_test.add_argument("pytest_args", nargs="*")

    args = parser.parse_args(argv)
    _setup_logging(args.verbose)
    handlers = {
        "ingest": cmd_ingest,
        "quality": cmd_quality,
        "dbt": cmd_dbt,
        "freshness": cmd_freshness,
        "compact": cmd_compact,
        "pipeline": cmd_pipeline,
        "test": cmd_test,
    }
    return handlers[args.command](args)


if __name__ == "__main__":
    raise SystemExit(main())
