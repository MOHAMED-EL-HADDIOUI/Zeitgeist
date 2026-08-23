# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project status

**Phases 0–1 implemented end-to-end (2026-08):** GDELT + RSS → bronze parquet → dbt silver/gold (DuckDB) → dbt tests + Great Expectations green → Streamlit reads gold. Same ingest code paths also run in AWS shapes that are assembled but unexecuted here: `functions/` Lambda handlers, `dags/` Airflow DAG, a CI workflow (ruff → pytest → `terraform validate` matrix), a CI-only `Makefile` (including `make lambda-package` which bundles `src/zeitgeist` + `functions/` into `build/lambda/zeitgeist-ingest.zip` for `terraform/core`), and validated Terraform that has **never been applied** (no AWS credentials on this box). Streaming (Redpanda/Jetstream/Reddit live), Glue, narrative-lag scoring, and `terraform apply` are deferred to when credentials exist. `project.txt` remains the authoritative spec; its phase plan defines build order.

Zeitgeist is a real-time news & social-media trend intelligence platform. Its analytical core is the **narrative-lag score**: for each trending topic, which side (social vs. mainstream news) broke it first and by how much. A social-volume spike with no news coverage yet is the breaking-news/anomaly signal. Everything else in the stack exists to feed that metric.

## Architecture (from project.txt)

Data flows left → right through a medallion lakehouse:

```
Bluesky Jetstream (WS firehose) ─┐
Reddit (PRAW, OAuth)  ───────────┤→ Redpanda (Kafka-API, Docker) → Python consumer
GDELT (15-min refresh) ──────────┤   (confluent-kafka; VADER sentiment + spaCy NER,
Public RSS (BBC/Reuters/…) ──────┘    windowed trend counts)
                                        ↓
        S3 + Apache Iceberg (bronze → silver → gold) → Athena + dbt → API Gateway/Lambda → Streamlit
```

- **Ingestion split by duty cycle**: scheduled pulls (Reddit, GDELT, RSS) run on Lambda + EventBridge Scheduler; the always-open Bluesky WebSocket runs on a small EC2/Fargate task.
- **Batch reprocessing** (compaction, backfills) is AWS Glue on a schedule, never always-on.
- **Orchestration**: Airflow DAGs are built and demoed locally via Docker; the real cloud schedule is Step Functions/EventBridge.
- **Surrounding concerns**: Terraform for *every* resource (`apply`/`destroy` on demand), GitHub Actions CI/CD (lint, test, `terraform plan`, deploy), dbt tests + Great Expectations for quality, CloudWatch alarms + AWS Budgets for cost guardrails.

## Commands (local, no `make` needed)

All run with the venv at `C:\Users\asus\.venvs\zeitgeist` (PowerShell):

```powershell
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" ingest   # GDELT+RSS -> bronze parquet
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" dbt      # dbt build (duckdb target)
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" quality  # Great Expectations on silver
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" freshness # dbt source freshness over bronze
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" test     # pytest
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" pipeline # ingest + freshness + dbt + quality in order
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" compact # merge small bronze parquets (maintenance)
& "C:\Users\asus\.venvs\zeitgeist\Scripts\streamlit.exe" run dashboard/app.py
```

Single test and lint (CI runs the same thing via `ruff check src functions`; the `Makefile` is CI-only, ignore it on this Windows box):

```powershell
& "C:\Users\asus\.venvs\zeitgeist\Scripts\python.exe" -m pytest tests/test_gdelt.py::test_name -x
& "C:\Users\asus\.venvs\zeitgeist\Scripts\ruff.exe" check src functions
```

`-v` is a *global* flag and must come before the subcommand (`zeitgeist -v ingest`). Data lands under `C:\Users\asus\zeitgeist-data` (lake / checkpoints / dbt DuckDB, overridable via the `ZEITGEIST_DATA_DIR` env var), never in the OneDrive-synced repo — sync locks corrupt DuckDB and re-sync every parquet rewrite.

## Gotchas that already cost time (don't rediscover)

- **DuckDB is single-writer.** dbt owns the `.duckdb` file; the dashboard and GE open it `read_only`; ingest is pure pyarrow and never touches it.
- **GDELT base URL is `http://`, not `https://`** — the HTTPS endpoint has a cert mismatch (`*.storage.googleapis.com`). Integrity comes from the manifest md5, not TLS. Manifest lines are `<size> <md5> <url>`; the file kind is `filename.split(".")[1]`, not `[0]` (that's the timestamp).
- **export.CSV is tab-separated, headerless, 61 columns, no quoting.** Read every column as string via pyarrow with `quote_char=False` and `ConvertOptions(column_types=...)` — pyarrow 24's `read_csv` has no `schema=` kwarg.
- **dbt v2/Fusion is a trap**: adapters pin dbt 1.x. All three (`dbt-core`, `dbt-duckdb`, `dbt-athena`) are pinned in pyproject.
- **Single `dbt/models/sources.yml`** with a `{% if target.type == 'duckdb' %}` conditional `external_location`. Two per-target source files collide because dbt registers all sources at parse time before `enabled` is honored.
- **dbt project `vars:` values are not recursively templated** — `env_var(...)` must be called directly in the template, not stored in a var.
- **Great Expectations v1 API only** (v0.x is removed but dominates search results). `Checkpoint` takes `validation_definitions=`, not `validations=`. It logs INFO spam *during import* and re-installs INFO handlers in `get_context` — `quality/suite.py` silences it pre-import and disables `progress_bars`.
- **feedparser `*_parsed` is already UTC** — convert with `calendar.timegm`, never `time.mktime` (local tz).
- **Budgets "stop EC2" is not its own action type.** AWS models it as `aws_budgets_budget_action` with `action_type = "RUN_SSM_DOCUMENTS"` and an `ssm_action_definition { action_sub_type = "STOP_EC2_INSTANCES" ... }` (needs explicit region + instance IDs). `STOP_EC2_INSTANCES` as a top-level action type fails validation.
- **`terraform validate` needs the AWS provider downloaded** (`terraform init -backend=false` once per dir). The provider binary is huge; on this box it can hit a transient "timeout waiting for plugin to start" — just re-run.

## Data-source constraints (they shape the code)

- **Reddit**: requires a pre-approved OAuth app (policy since late 2025); appending `.json` to URLs stopped working May 2026 — always go through PRAW with registered OAuth credentials. ~100 QPM, non-commercial use only.
- **Bluesky Jetstream**: public WebSocket, no auth, lighter than the raw firehose — the real-time differentiator (not the X/Twitter API).
- **GDELT**: free, 100+ languages, files refresh every 15 minutes — don't poll more often.
- **RSS**: no auth, effectively unlimited.
- **Streaming backlog** (deferred to when credentials exist): Bluesky Jetstream via the WebSocket firehose (works from home; no API key needed), Reddit live firehose through PRAW/Websockets, X/Twitter firehose (enterprise tiers only — not feasible for this project).

## AWS cost discipline (design constraint, not a footnote)

New AWS accounts get ~$200 credit ($300 with onboarding tasks) over 6 months, after which the account closes or bills normally. Consequences for any code/infra written here:

- Anything that must run **forever** goes on always-free services (Lambda's free tier). Anything always-on but not free (Redpanda broker, Bluesky listener instance, ~$7-8/mo t3.micro) exists only during active build weeks and is torn down with `terraform destroy` afterwards.
- **Phase 0 comes first**: AWS Budget with alert + a native Budgets Action that stops EC2 the moment spend crosses a threshold (no custom shutoff Lambda — AWS exposes the shutoff as an SSM automation sub-action). Never skip ahead of it.

## Working in this folder

- Windows dev box; shell is PowerShell (Bash available). This folder lives in **OneDrive** — keep generated artifacts (venvs, `__pycache__`, build output, Terraform state, Airflow/Docker volumes) out of OneDrive-synced paths or add them to `.gitignore`/sync exclusions.
- `.claude/settings.json` pins this project to a TokenRouter-proxied model (`qwen/qwen3.8-max-free`) for all model tiers. It contains a live API token: never print it, copy it into other files, or commit it anywhere.
