"""Great Expectations v1 quality gate over the silver layer (local-only).

Ephemeral context + pandas datasource: GE keeps no state here and is deliberately
excluded from any Lambda bundle. Silver tables are read from the dbt-owned DuckDB
file in read-only mode, so this gate never contends with dbt's single writer.

One suite per silver table, <= 6 expectations each - keep the gate sharp and
extend deliberately.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

log = logging.getLogger(__name__)

# GE logs docs-decorator registration spam at INFO *during import* - silence it
# before the import runs. Keep warnings and above.
logging.getLogger("great_expectations").setLevel(logging.WARNING)

import duckdb
import great_expectations as gx
import pandas as pd
from great_expectations.data_context.types.base import ProgressBarsConfig

# base.py re-asserts INFO on its own child logger *during import* - the child's
# explicit level wins over the parent's WARNING, so silence it again here.
logging.getLogger("great_expectations.data_context.types.base").setLevel(logging.WARNING)

FLOOR = pd.Timestamp("2020-01-01")  # nothing older than this is plausible


@dataclass(frozen=True)
class SuiteSpec:
    """One silver table's GE suite: identity, the DuckDB query that loads it,
    and the expectation builder. Typed so mypy can check every call site."""

    table: str
    query: str
    build: Callable[[gx.ExpectationSuite], None]


def _silver_gdelt_events_suite(suite: gx.ExpectationSuite) -> None:
    suite.add_expectation(gx.expectations.ExpectTableRowCountToBeBetween(min_value=1))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column="event_id"))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeUnique(column="event_id"))
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(column="quadclass", value_set=[1, 2, 3, 4])
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToMatchRegex(column="source_url", regex=r"^https?://")
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="batch_ts",
            min_value=FLOOR,
            max_value=datetime.now(UTC).replace(tzinfo=None) + timedelta(days=1),
        )
    )


def _silver_rss_articles_suite(suite: gx.ExpectationSuite) -> None:
    suite.add_expectation(gx.expectations.ExpectTableRowCountToBeBetween(min_value=1))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column="link"))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeUnique(column="link"))
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToMatchRegex(column="link", regex=r"^https?://")
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToNotBeNull(column="article_domain")
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="published_utc",
            min_value=FLOOR,
            max_value=datetime.now(UTC).replace(tzinfo=None) + timedelta(days=1),
        )
    )


_SUITES: tuple[SuiteSpec, ...] = (
    SuiteSpec(
        table="silver_gdelt_events",
        query=(
            "select event_id, quadclass, source_url, batch_ts "
            "from main_silver.silver_gdelt_events"
        ),
        build=_silver_gdelt_events_suite,
    ),
    SuiteSpec(
        table="silver_rss_articles",
        query=(
            "select link, article_domain, published_utc "
            "from main_silver.silver_rss_articles"
        ),
        build=_silver_rss_articles_suite,
    ),
)


def run_quality_suites(settings) -> int:
    """Validate silver tables with GE; return 0 when every suite passes."""
    con = duckdb.connect(str(settings.duckdb_path), read_only=True)
    try:
        frames = {spec.table: con.sql(spec.query).df() for spec in _SUITES}
    finally:
        con.close()

    context = gx.get_context(mode="ephemeral")
    # get_context re-installs GE's own INFO handlers - silence them again.
    logging.getLogger("great_expectations").setLevel(logging.WARNING)
    # tqdm "Calculating Metrics" bars on stdout - off; this gate runs in CI/logs.
    context.variables.progress_bars = ProgressBarsConfig(globally=False, metric_calculations=False)
    datasource = context.data_sources.add_pandas("zeitgeist_pandas")

    failures = 0
    for spec in _SUITES:
        df = frames[spec.table]
        asset = datasource.add_dataframe_asset(name=spec.table)
        batch_definition = asset.add_batch_definition_whole_dataframe("whole_dataframe")
        suite = context.suites.add(gx.ExpectationSuite(name=f"{spec.table}_suite"))
        spec.build(suite)
        validation = context.validation_definitions.add(
            gx.ValidationDefinition(
                name=f"{spec.table}_validation",
                data=batch_definition,
                suite=suite,
            )
        )
        checkpoint = context.checkpoints.add(
            gx.Checkpoint(name=f"{spec.table}_checkpoint", validation_definitions=[validation])
        )
        result = checkpoint.run(batch_parameters={"dataframe": df})

        status = "PASS" if result.success else "FAIL"
        log.info("GE %s: %s (%d rows)", spec.table, status, len(df))
        if not result.success:
            failures += 1
            for run_result in result.run_results.values():
                for r in run_result.results:
                    if r.success:
                        continue
                    name = r.expectation_config.type if r.expectation_config else "?"
                    log.warning("  failed: %s -> %s", name, r.result)

    return 1 if failures else 0
