# AGENTS.md

Zeitgeist: news & social-media trend intelligence. Core metric is the **narrative-lag score** (social vs. news: who broke a topic first). Authoritative spec: `project.txt`. Deeper dev context + full gotcha list: `CLAUDE.md`. Design decisions (story matching, PII/governance): `docs/adr/` — read before changing schemas or social-source handling.

## Status (don't re-architect)

Phases 0–1 run end-to-end locally: GDELT+RSS ingest → bronze parquet (`pyarrow`) → dbt silver/gold (DuckDB) → dbt tests + Great Expectations → Streamlit reads gold.
AWS-shaped code (`functions/`, `dags/`, `terraform/budget|core`, `make lambda-package`, CI) is **written but never executed** — there are no AWS credentials here. Never attempt `terraform apply`. Streaming (Redpanda/Jetstream/Reddit live), Glue, narrative-lag scoring are deferred until credentials exist.

## Commands (Windows PowerShell; venv at `C:\Users\asus\.venvs\zeitgeist`)

```powershell
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" ingest   # GDELT+RSS -> bronze parquet (checkpointed, idempotent)
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" dbt      # dbt build (duckdb target); run AFTER ingest
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" quality  # Great Expectations on silver; needs bronze+dbt first
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" pipeline # ingest -> freshness -> dbt -> quality, in that order
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" compact  # merge small bronze parquets per partition (maintenance)
& "C:\Users\asus\.venvs\zeitgeist\Scripts\streamlit.exe" run dashboard/app.py
```

- `-v` is a *global* flag: `zeitgeist -v ingest`, never `zeitgeist ingest -v`.
- Single test / lint / typecheck (CI parity — CI runs exactly these via `make`):
  ```powershell
  & "C:\Users\asus\.venvs\zeitgeist\Scripts\python.exe" -m pytest tests/test_gdelt.py::test_name -x
  & "C:\Users\asus\.venvs\zeitgeist\Scripts\ruff.exe" check src functions
  & "C:\Users\asus\.venvs\zeitgeist\Scripts\mypy.exe"
  ```
- The `Makefile` is **CI-only** (bash paths); ignore it locally.

## Environment rules

- All data goes under `C:\Users\asus\zeitgeist-data` (override via `ZEITGEIST_DATA_DIR`; copy `.env.example` → `.env`). Never write lake/DuckDB artifacts into this repo folder — it's OneDrive-synced and sync locks corrupt DuckDB and thrash parquet.
- **DuckDB single-writer**: only dbt writes `zeitgeist.duckdb`; dashboard and Great Expectations open it `read_only=True`; ingest never touches DuckDB.
- Config lives in `config/settings.yaml` (Reddit disabled until OAuth app approved; GDELT backfill count = `initial_backfill_batches`).

## Hard-won gotchas (verified against code)

- **dbt**: adapters pin dbt 1.x — do not upgrade to dbt v2/Fusion (`dbt-core<2.0`, `dbt-duckdb==1.11.0`, `dbt-athena==1.11.0`). One shared `dbt/models/sources.yml` with `{% if target.type == 'duckdb' %}` conditional `external_location` — splitting sources per target breaks at parse time. `env_var(...)` must be called directly in templates, not stored in `vars:` (no recursive templating). All dialect differences live in four macros (`parse_batch_ts`, `parse_sql_date`, `json_get_element`, `regexp_extract_first`).
- **GDELT**: base URL is `http://` (HTTPS endpoint has cert mismatch; integrity comes from manifest md5, verified automatically for the newest batch via `land_batch(manifest_by_name=...)`). `export.CSV` is tab-separated, headerless, 61 columns — read via pyarrow with all-string types and `quote_char=False` (pyarrow 24 has no `schema=` kwarg). File kind is `filename.split(".")[1]`, not `[0]` (that's the timestamp). Files refresh every 15 min — never poll faster. Catch-up is capped by `sources.gdelt.max_batches_per_run` and drains oldest-first.
- **DuckDB writer lock**: `zeitgeist dbt` takes a `<duckdb>.lock` file next to the DB (stale after `ZEITGEIST_DBT_LOCK_STALE_MINUTES`, default 120). If a run dies weirdly and the lock lingers, delete it or wait out staleness.
- **Great Expectations**: v1 API only (search results are polluted with removed v0.x). `Checkpoint(validation_definitions=[...])`. It spams INFO logs during import — `quality/suite.py` silences pre-import; keep that.
- **Timestamps**: feedparser `*_parsed` is already UTC — use `calendar.timegm`, never `time.mktime`.
- **Terraform**: each dir needs `terraform init -backend=false` once before `validate`; provider download can transiently time out — just re-run. Budgets EC2-stop is modeled as Budgets Action with `action_type = "RUN_SSM_DOCUMENTS"` + sub-type `STOP_EC2_INSTANCES`.
- **Reddit**: `.json` URL suffixing is dead (May 2026); PRAW with registered OAuth only, ~100 QPM. Author handles are sha256-pseudonymized at ingest by default (`ZEITGEIST_REDDIT_PSEUDONYMIZE_AUTHORS`, ADR-0002).

## Secrets & safety

- `.claude/settings.json` contains a **live API token** — never print, copy, or commit it. Same for `.env`.
- AWS cost discipline drives design: always-on-but-paid resources exist only during build weeks and get torn down (`terraform destroy`); Phase 0 budget guardrail must precede any cloud spend.
