# AGENTS.md

Zeitgeist: news & social-media trend intelligence. Core metric is **narrative-lag score** (social vs. news: who broke it first). Authoritative spec: `project.txt`. Deeper dev context + full gotcha list: `CLAUDE.md`. Design decisions (story matching, PII): `docs/adr/` — read before changing schemas or social-source handling.

## Status (don't re-architect)

Phases 0–1 run end-to-end locally: GDELT+RSS ingest → bronze parquet (`pyarrow`, zstd) → dbt silver/gold (DuckDB) → dbt tests + Great Expectations → Streamlit reads gold.
AWS-shaped code (`functions/` Lambda handlers, `dags/zeitgeist_ingest.py`, `terraform/budget|core`, `make lambda-package` → `build/lambda/zeitgeist-ingest.zip`, CI `terraform validate` matrix) is **written but never executed** — no AWS credentials. Never attempt `terraform apply`. Streaming (Redpanda/Jetstream/Reddit live), Glue, narrative-lag scoring are deferred.

## Commands (Windows PowerShell; venv at `C:\Users\asus\.venvs\zeitgeist` — Python 3.12, `requires-python = ">=3.12,<3.14"`)

```powershell
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" ingest     # GDELT+RSS -> bronze parquet (checkpointed, idempotent)
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" freshness  # dbt source freshness over bronze
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" dbt        # dbt build (duckdb target); run AFTER ingest
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" quality    # Great Expectations on silver; needs bronze+dbt first
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" pipeline   # ingest -> freshness -> dbt -> quality, in that order
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" compact    # merge small bronze parquets per partition (maintenance, not part of pipeline)
& "C:\Users\asus\.venvs\zeitgeist\Scripts\zeitgeist.exe" test       # pytest wrapper; or call pytest directly
& "C:\Users\asus\.venvs\zeitgeist\Scripts\streamlit.exe" run dashboard/app.py
```

- `-v` is a *global* flag: `zeitgeist -v ingest`, never `zeitgeist ingest -v`.
- Single test / lint / typecheck (CI parity — CI runs exactly these via `make`):
  ```powershell
  & "C:\Users\asus\.venvs\zeitgeist\Scripts\python.exe" -m pytest tests/test_gdelt.py::test_name -x
  & "C:\Users\asus\.venvs\zeitgeist\Scripts\python.exe" -m pytest -k "not e2e" -x  # skip slow e2e (~15-30s real dbt build)
  & "C:\Users\asus\.venvs\zeitgeist\Scripts\ruff.exe" check src functions
  & "C:\Users\asus\.venvs\zeitgeist\Scripts\mypy.exe"  # checks src/zeitgeist, functions, quality per pyproject.toml
  ```
- `Makefile` is **CI-only** (bash paths, `make install`/`make lint`/`make typecheck`/`make test`/`make lambda-package`); ignore it locally.

## Environment & layout

- All data goes under `~/zeitgeist-data` portable default (`Path.home() / "zeitgeist-data"` in `src/zeitgeist/config.py`), overridden on this box via `ZEITGEIST_DATA_DIR` in `.env` → `C:\Users\asus\zeitgeist-data` (copy `.env.example` → `.env`). Derived: `lake/` (bronze parquet, hive `bronze/{table}/date=YYYY-MM-DD/hour=HH/part-*.parquet`), `checkpoints/` (`gdelt.json`/`rss.json`/`reddit.json`), `dbt/zeitgeist.duckdb`. Never write lake/DuckDB artifacts into this repo folder — OneDrive sync locks corrupt DuckDB and thrash parquet.
- **DuckDB single-writer**: only dbt writes `zeitgeist.duckdb` (via `duckdb_writer_lock()` in `src/zeitgeist/cli.py:46`); dashboard (`dashboard/app.py:45`) and Great Expectations (`quality/suite.py:106`) open it `read_only=True`; ingest never touches DuckDB.
- Config: `config/settings.yaml` is optional — `src/zeitgeist/config.py:148` resolves env > yaml > defaults. Every field must have a sane env default (Lambda ships without repo `config/`). Reddit disabled until OAuth approved; GDELT backfill = `sources.gdelt.initial_backfill_batches` (8), per-run cap = `max_batches_per_run` (32, 0=unlimited).
- Tests: no network — `tests/conftest.py` provides `FakeSession`/`FakeResponse`. Unit tests mock HTTP; `tests/test_e2e_pipeline.py` wires real pyarrow land → real `cmd_dbt` → GE gate with fixture zips.

## Architecture boundaries

- `src/zeitgeist/` — ingesters (`gdelt.py`, `rss.py`, `reddit.py` gated), `lake.py` (`LocalFSWriter`/`S3Writer` via `objectstore.py`), `checkpoint.py` (atomic `.tmp`→`.bak` JSON), `contracts.py` (bronze schema validation), `cli.py` entrypoint.
- `dbt/` — dual-target (`duckdb` local / `athena` cloud) project, `profiles.yml` + `dbt_project.yml` (`require-dbt-version: [">=1.11.0","<2.0.0"]`). Single `models/sources.yml`; dialect differences isolated to four macros (`parse_batch_ts`, `parse_sql_date`, `json_get_element`, `regexp_extract_first`).
- `quality/` — GE v1 only, ephemeral pandas datasource; excluded from Lambda bundle.
- `functions/` + `terraform/` — cloud shapes; validated but never applied.

## Hard-won gotchas (verified against code)

- **dbt**: pin `dbt-core<2.0`, `dbt-duckdb==1.11.0`, `dbt-athena==1.11.0` — adapters break on v2/Fusion. One shared `dbt/models/sources.yml:24` with `{% if target.type == 'duckdb' %}` conditional `external_location` — splitting per-target files collides at parse time. `env_var(...)` must be called directly in templates, not via `vars:` (no recursive templating).
- **GDELT**: base URL is `http://` (`src/zeitgeist/gdelt.py:38` — HTTPS cert mismatch, integrity via manifest md5 verified in `land_batch(manifest_by_name=...)` for newest batch). `export.CSV` is tab-separated, headerless, 61 columns — read via pyarrow with all-string `column_types` and `quote_char=False` (pyarrow 24 has no `schema=` kwarg). File kind is `filename.split(".")[1]` not `[0]`. Files refresh every 15 min on :00/:15/:30/:45 — never poll faster. Catch-up capped by `max_batches_per_run`, drains oldest-first (`gdelt.py:325`).
- **DuckDB writer lock**: `zeitgeist dbt` takes `<duckdb>.lock` next to DB (`src/zeitgeist/cli.py:50`), stale after `ZEITGEIST_DBT_LOCK_STALE_MINUTES` (default 120). Delete it if a crashed run left it behind.
- **Great Expectations**: v1 API only (`Checkpoint(validation_definitions=[...])` in `quality/suite.py:133`). It spams INFO during import — `suite.py:22` silences pre-import; keep that.
- **Timestamps**: feedparser `*_parsed` is already UTC — use `calendar.timegm` (`src/zeitgeist/rss.py:47`), never `time.mktime`.
- **Terraform**: each `terraform/budget` and `terraform/core` needs `terraform init -backend=false` once before `validate`; provider download can timeout — just re-run. Budget EC2-stop is `aws_budgets_budget_action` with `action_type="RUN_SSM_DOCUMENTS"` + `ssm_action_definition { action_sub_type="STOP_EC2_INSTANCES" }` (`terraform/budget/main.tf:109`).
- **Reddit**: `.json` URL suffixing dead (May 2026); PRAW with registered OAuth only, ~100 QPM. Author handles sha256-pseudonymized at ingest by default (`ZEITGEIST_REDDIT_PSEUDONYMIZE_AUTHORS`, ADR-0002).

## Secrets & safety

- `.claude/settings.json` contains a **live API token** — never print, copy, or commit it. Same for `.env`.
- AWS cost discipline: always-on-but-paid resources (Redpanda, Bluesky listener t3.micro ~$7-8/mo) exist only during build weeks and are torn down (`terraform destroy`); Phase 0 budget guardrail must precede any cloud spend.
