# Zeitgeist

Real-time news & social-media trend intelligence platform. Phases 0–1 (batch
pipeline) are implemented local-first and AWS-ready: GDELT + RSS land as
bronze parquet, dbt models them into silver/gold, Great Expectations checks
quality, and a Streamlit dashboard reads the gold layer.

- Full architecture spec: `project.txt`
- Dev context: `CLAUDE.md`
- Design decisions (story matching, data governance): `docs/adr/`

## Local setup (Windows / PowerShell)

Everything runs locally — no AWS credentials needed. The venv and all data
live **outside OneDrive** (sync locks corrupt DuckDB and re-sync every
parquet rewrite):

- venv: `C:\Users\asus\.venvs\zeitgeist` (Python 3.12)
- data: `C:\Users\asus\zeitgeist-data` (lake, checkpoints, dbt DuckDB) —
  override with `ZEITGEIST_DATA_DIR`

```powershell
# one-time
python -m venv C:\Users\asus\.venvs\zeitgeist
& "C:\Users\asus\.venvs\zeitgeist\Scripts\pip.exe" install -e .
Copy-Item .env.example .env   # then edit as needed
```

## The pipeline

```powershell
$vg = "C:\Users\asus\.venvs\zeitgeist\Scripts"

& "$vg\zeitgeist.exe" ingest     # GDELT (15-min grid, capped catch-up) + RSS -> bronze parquet
& "$vg\zeitgeist.exe" freshness  # dbt source freshness gate over bronze
& "$vg\zeitgeist.exe" dbt        # dbt build -> silver + gold (DuckDB)
& "$vg\zeitgeist.exe" quality    # Great Expectations gate on silver
& "$vg\zeitgeist.exe" test       # pytest

# or all of it in order:
& "$vg\zeitgeist.exe" pipeline   # ingest -> freshness -> dbt -> quality

# maintenance: merge the many small 15-min parquet files per partition hour
& "$vg\zeitgeist.exe" compact

& "$vg\streamlit.exe" run dashboard/app.py   # gold dashboard
```

`ingest` is checkpointed and idempotent: a second run picks up only new
GDELT batches / unseen RSS links. GDELT runs on the 15-minute grid, so the
first run backfills `initial_backfill_batches` (see `config/settings.yaml`)
and later runs catch up from the last checkpoint.

## Layout

| Path | What |
|---|---|
| `src/zeitgeist/` | ingesters (gdelt, rss, reddit-gated), lake writer, checkpoints, CLI |
| `dbt/` | dual-target project (DuckDB local / Athena-ready), staging→silver→gold |
| `quality/` | Great Expectations v1 suites over silver (local-only) |
| `dashboard/app.py` | Streamlit over gold (DuckDB read-only — dbt owns the writer) |
| `terraform/budget/` | Phase 0 cost guardrail: budget + SNS + EC2-stop Budgets Action |
| `terraform/core/` | S3 lake, IAM, ingest Lambdas, EventBridge schedules |
| `dags/zeitgeist_ingest.py` | Airflow DAG (write-only; Phase 4) |
| `functions/` | Lambda handlers wrapping the same ingest code paths |

## Terraform (written + validated, NEVER applied)

```powershell
cd terraform\budget
terraform init -backend=false
terraform validate
```

The budget module wires a native Budgets Action (`RUN_SSM_DOCUMENTS` with the
`STOP_EC2_INSTANCES` sub-type — how AWS models a native EC2 shutoff) at 100%
of a monthly limit, plus SNS alerting at 80%. There are no AWS credentials on
this machine, so nothing here has been or should be applied.

## Deferred (explicit)

S3Writer execution, dbt-athena runs, `terraform apply`, streaming (Redpanda /
Jetstream / Reddit live), Glue, narrative-lag scoring, CI/CD, Airflow demo —
all post-Phase-1, once AWS credentials exist.
