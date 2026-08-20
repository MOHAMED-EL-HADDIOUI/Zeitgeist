"""Airflow DAG for the Zeitgeist batch pipeline (WRITE-ONLY - Phase 4).

This file is not executed locally (no Airflow installed); it mirrors the exact
task ordering of the `zeitgeist` CLI so the cloud migration is a DAG swap,
not a rewrite:

    ingest -> dbt build -> quality gate

`max_active_runs=1` is load-bearing: DuckDB is single-writer, so two dbt runs
(or a dbt run against an in-flight ingest) would corrupt the file.
"""

from datetime import UTC, datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "zeitgeist",
    "retries": 1,
    "retry_delay_minutes": 2,
}


def _zeitgeist(*args: str) -> None:
    """Run the zeitgeist CLI in-process and raise on failure."""
    from zeitgeist.cli import main

    if main(list(args)):
        raise SystemExit(f"zeitgeist {' '.join(args)} failed")


with DAG(
    dag_id="zeitgeist_ingest",
    default_args=default_args,
    description="GDELT+RSS ingest -> dbt silver/gold -> GE quality gate",
    start_date=datetime(2026, 8, 17, tzinfo=UTC),
    schedule="*/15 * * * *",  # GDELT's 15-minute batch grid
    catchup=False,
    max_active_runs=1,
    tags=["zeitgeist", "batch"],
) as dag:
    ingest = PythonOperator(
        task_id="ingest",
        python_callable=_zeitgeist,
        op_args=["ingest"],
    )
    dbt_build = PythonOperator(
        task_id="dbt_build",
        python_callable=_zeitgeist,
        op_args=["dbt"],
    )
    quality = PythonOperator(
        task_id="quality",
        python_callable=_zeitgeist,
        op_args=["quality"],
    )

    ingest >> dbt_build >> quality
