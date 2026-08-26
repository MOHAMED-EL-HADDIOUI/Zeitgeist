<p align="center">
  <img src="assets/logo.svg" width="900" alt="Zeitgeist — Trend Intelligence"/>
</p>

<p align="center">
  <a href="https://github.com/MOHAMED-EL-HADDIOUI/Zeitgeist"><img src="https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python 3.12"/></a>
  <a href="https://github.com/MOHAMED-EL-HADDIOUI/Zeitgeist"><img src="https://img.shields.io/badge/dbt-1.11-FF694B?style=for-the-badge&logo=dbt&logoColor=white" alt="dbt 1.11"/></a>
  <a href="https://github.com/MOHAMED-EL-HADDIOUI/Zeitgeist"><img src="https://img.shields.io/badge/DuckDB-1.5-FFF000?style=for-the-badge&logo=duckdb&logoColor=black" alt="DuckDB"/></a>
  <a href="https://github.com/MOHAMED-EL-HADDIOUI/Zeitgeist"><img src="https://img.shields.io/badge/Parquet-zstd-00ADD8?style=for-the-badge&logo=apacheparquet&logoColor=white" alt="Parquet"/></a>
  <a href="https://github.com/MOHAMED-EL-HADDIOUI/Zeitgeist"><img src="https://img.shields.io/badge/Streamlit-Gold-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white" alt="Streamlit"/></a>
</p>

<p align="center">
  <strong>Real-time news × social trend intelligence with a real analytical product: who broke the story first.</strong><br/>
  <em>Narrative-lag — <code>lag = t<sub>social</sub> − t<sub>news</sub></code>. Social spike + no news yet = breaking signal.</em>
</p>

<p align="center">
  <a href="https://github.com/MOHAMED-EL-HADDIOUI/Zeitgeist"><img src="https://img.shields.io/badge/Phase_0--1-Live-22c55e?style=flat-square" alt="Phase 1 Live"/></a>
  <img src="https://img.shields.io/badge/Local--first-DuckDB-0ea5e9?style=flat-square" alt="Local first"/>
  <img src="https://img.shields.io/badge/AWS--ready-Terraform-7c3aed?style=flat-square" alt="AWS ready"/>
  <img src="https://img.shields.io/badge/GE-v1-ff6b6b?style=flat-square" alt="Great Expectations v1"/>
  <a href="#-author--contact"><img src="https://img.shields.io/badge/Portfolio-Visit-0ea5e9?style=flat-square&logo=netlify&logoColor=white" alt="Portfolio"/></a>
</p>

<p align="center">
  <a href="https://github.com/MOHAMED-EL-HADDIOUI/Zeitgeist">GitHub</a> •
  <a href="https://www.linkedin.com/in/mohamed-el-haddioui-ba8ba8170/">LinkedIn</a> •
  <a href="https://mohamedelhaddioui.netlify.app/">Portfolio</a> •
  <a href="mailto:mohamedelhaddioui99@gmail.com">Email</a>
</p>

---

## ✨ Why Zeitgeist?

Most portfolio pipelines stop at **A → B**. Zeitgeist ships an **analytical product**:

> For every trending topic — **which side broke it first, and by how much?**

- **GDELT** (news event) vs **RSS** (editorial) vs **Reddit/Bluesky** (social) — same story, different clocks
- **Narrative-lag score** powers the anomaly signal — a social-volume spike with zero news coverage yet = breaking news, before it trends
- Think *Dataminr / Brandwatch*, rebuilt end-to-end so every layer is explainable in an interview

Same idea from `project.txt`, built local-first so it runs **without any AWS credentials**.

---

## 🧭 Architecture

```mermaid
flowchart LR
  GDELT["GDELT<br/>15-min grid"] --> INGEST
  RSS["RSS<br/>BBC / Reuters / …"] --> INGEST
  REDDIT["Reddit<br/>PRAW OAuth · gated"] -.-> INGEST
  BLUESKY["Bluesky Jetstream<br/>WS firehose"] -.-> STREAM

  INGEST["Python Ingest<br/>checkpoint + contracts"] --> BRONZE[("Bronze<br/>Parquet zstd<br/>hive date/hour")]
  STREAM["Redpanda<br/>Kafka API"] -.-> BRONZE

  BRONZE --> DBT["dbt · DuckDB local / Athena cloud"]
  DBT --> SILVER[("Silver<br/>deduped + typed")]
  SILVER --> GOLD[("Gold<br/>daily_source_volume<br/>top_domains")]
  SILVER --> GE{{"Great Expectations<br/>v1 Gate"}}
  GOLD --> DASH["Streamlit<br/>read_only Gold"]

  classDef live fill:#0ea5e9,stroke:#0284c7,color:#fff
  classDef future fill:#1e293b,stroke:#475569,color:#94a3b8,stroke-dasharray: 6 4
  class GDELT,RSS,INGEST,BRONZE,DBT,SILVER,GOLD,GE,DASH live
  class REDDIT,BLUESKY,STREAM future
```

**Solid = Phase 0–1 live locally · Dashed = deferred until cloud credentials**

| Layer | Does what | Tools |
|---|---|---|
| **Ingest** | Scheduled pulls, idempotent, 15-min grid | `src/zeitgeist/gdelt.py` + `rss.py`, `checkpoint.py`, `contracts.py` |
| **Lake** | Hive-partitioned bronze `bronze/{table}/date=YYYY-MM-DD/hour=HH/part-*.parquet` | `pyarrow` + `zstd`, `lake.py` `LocalFSWriter`/`S3Writer` |
| **Transform** | `staging → silver → gold`, tests + docs | **dbt** dual-target DuckDB/Athena |
| **Quality** | 6-expectation suites over silver, ephemeral | **Great Expectations v1** (`quality/suite.py`) |
| **Serve** | Gold dashboard, single-writer safe | **Streamlit** `dashboard/app.py` (`read_only=True`) |
| **Infra** | Budget guardrail + lake/IAM/Lambda shapes | **Terraform** `budget`/`core` — *validated, never applied* |

> **Docs:** `project.txt` is the spec · `CLAUDE.md` deep dev notes · `docs/adr/0001` story-matching · `docs/adr/0002` PII governance

---

## 🚀 Quick Start — 2 minutes

> **Windows + PowerShell** — venv & data live **outside OneDrive** (sync locks corrupt DuckDB and thrash parquet).

```powershell
# 1 — one-time setup
python -m venv C:\Users\asus\.venvs\zeitgeist
& "C:\Users\asus\.venvs\zeitgeist\Scripts\pip.exe" install -e ".[dev]"
Copy-Item .env.example .env   # → edit ZEITGEIST_DATA_DIR if needed

# 2 — run the pipeline
$vg = "C:\Users\asus\.venvs\zeitgeist\Scripts"

& "$vg\zeitgeist.exe" ingest     # GDELT (15-min grid, capped catch-up) + RSS → bronze
& "$vg\zeitgeist.exe" freshness  # dbt source freshness over bronze (warn 2h / error 24h)
& "$vg\zeitgeist.exe" dbt        # dbt build → silver + gold (DuckDB)
& "$vg\zeitgeist.exe" quality    # GE gate on silver
& "$vg\zeitgeist.exe" test       # pytest (add -k "not e2e" to skip 15-30s e2e)

# one-command equivalent:
& "$vg\zeitgeist.exe" pipeline   # ingest → freshness → dbt → quality
& "$vg\zeitgeist.exe" compact    # maintenance: merge small 15-min files per partition

# 3 — dashboard
& "$vg\streamlit.exe" run dashboard/app.py
```

**Idempotent by design:** re-running `ingest` lands only new GDELT batches / unseen RSS links — checkpointed in `{data_dir}/checkpoints/` (`gdelt.json`, `rss.json`). First run backfills `initial_backfill_batches` (8) from `config/settings.yaml`; later runs catch up from checkpoint, capped by `max_batches_per_run` (32) and draining oldest-first.

---

## 📦 Data Layout & Config

```
~/zeitgeist-data            ← portable default (Path.home() / "zeitgeist-data")
  lake/bronze/{table}/date=YYYY-MM-DD/hour=HH/part-*.parquet
  checkpoints/gdelt.json    ← last_batch YYYYMMDDHHMMSS
  checkpoints/rss.json      ← ring of link hashes (≤20k)
  dbt/zeitgeist.duckdb      ← single-writer (dbt only; dashboard + GE open read_only)

C:\Users\asus\zeitgeist-data  ← this box via ZEITGEIST_DATA_DIR in .env
```

`config/settings.yaml` is **optional** — `src/zeitgeist/config.py` resolves `env > yaml > defaults`. Lambda ships without the repo `config/` dir, so every setting has a sane env fallback. Never write lake/DuckDB artifacts into the repo folder.

**DuckDB is single-writer.** `zeitgeist dbt` takes `zeitgeist.duckdb.lock` (stale after 120 min, `ZEITGEIST_DBT_LOCK_STALE_MINUTES`); delete it if a crashed run left it behind. Dashboard & GE always open `read_only=True`.

---

## 🧪 Quality & Tests

```powershell
& "C:\Users\asus\.venvs\zeitgeist\Scripts\python.exe" -m pytest tests/test_gdelt.py::test_name -x
& "C:\Users\asus\.venvs\zeitgeist\Scripts\python.exe" -m pytest -k "not e2e" -x
& "C:\Users\asus\.venvs\zeitgeist\Scripts\ruff.exe" check src functions
& "C:\Users\asus\.venvs\zeitgeist\Scripts\mypy.exe"   # src/zeitgeist + functions + quality
```

- **No network in tests** — `tests/conftest.py` `FakeSession`/`FakeResponse`; unit suites mock every HTTP seam
- **E2E** (`tests/test_e2e_pipeline.py`) — real pyarrow land → real `cmd_dbt` → GE gate with fixture zips in `tests/fixtures/` — intentionally slow (~15–30s) but kept in default run for CI parity; skip with `-k "not e2e"`
- `zeitgeist -v ingest` — `-v` is a **global** flag, must precede the subcommand
- `Makefile` is **CI-only** (bash, `make lint`/`typecheck`/`test`/`lambda-package`); ignore locally — CI (` .github/workflows/ci.yml`) runs `ruff → mypy → pytest → terraform validate` matrix

---

## 🏗️ Project Structure

| Path | What |
|---|---|
| `src/zeitgeist/` | `gdelt.py`, `rss.py`, `reddit.py` (gated), `lake.py`, `objectstore.py`, `checkpoint.py`, `contracts.py`, `cli.py` |
| `dbt/` | Dual-target project (`profiles.yml` `duckdb`/`athena`), `models/sources.yml` (single file, target-conditional `external_location`), 4 dialect macros |
| `quality/` | GE v1 — ephemeral pandas datasource, excluded from Lambda bundle |
| `dashboard/app.py` | Streamlit over gold (`CACHE_TTL_SECONDS=600`, friendly missing-DB message) |
| `terraform/budget` | Phase 0 guardrail — `RUN_SSM_DOCUMENTS` / `STOP_EC2_INSTANCES` at 100% + SNS at 80% |
| `terraform/core` | S3 lake, IAM, ingest Lambdas, EventBridge |
| `functions/` | Lambda handlers wrapping the same ingest code paths |
| `dags/zeitgeist_ingest.py` | Airflow DAG (write-only, Phase 4) |

---

## 🔮 Roadmap

| Phase | Ships | Status |
|---|---|---|
| **0 — Day 1** | Budget + auto-stop guardrail, repo + Terraform skeleton | ✅ Done |
| **1 — Wks 1–2** | GDELT+RSS → bronze → dbt → gold → dashboard | ✅ Done (local DuckDB) |
| **2 — Wks 3–4** | Redpanda + Bluesky/Reddit live, VADER + spaCy | ⏳ Deferred — needs creds |
| **3 — Wk 5** | **Narrative-lag + breaking-news anomaly**, SNS alerts | ⏳ Design in `docs/adr/0001` |
| **4 — Wk 6+** | CI/CD, CloudWatch, polished public demo | ⏳ Terraform validated, not applied |

**Deferred explicitly:** `S3Writer` execution, `dbt-athena` runs, `terraform apply`, Glue, streaming — all post-Phase-1.

---

## ⚠️ Gotchas (hard-won, verified)

- **GDELT** is `http://` (not `https://` — cert mismatch; integrity via manifest `md5` for newest batch) · `export.CSV` is **tab-separated, headerless, 61 cols**, all-string via `pyarrow` `quote_char=False` · kind = `filename.split(".")[1]` · grid `:00/:15/:30/:45`
- **dbt** pins `dbt-core<2.0`, `dbt-duckdb==1.11.0`, `dbt-athena==1.11.0` · single `sources.yml` with `{% if target.type == 'duckdb' %}` · `env_var()` must be called directly, not via `vars:`
- **feedparser** `*_parsed` is already UTC — `calendar.timegm`, never `time.mktime`
- **GE** is **v1 only** (`Checkpoint(validation_definitions=[...])`) and spams INFO on import — `quality/suite.py:22` silences it
- **Reddit** `.json` suffix dead (May 2026) — **PRAW OAuth only**, ~100 QPM; authors sha256-pseudonymized (`ZEITGEIST_REDDIT_PSEUDONYMIZE_AUTHORS`)

Full list with file:line refs → `AGENTS.md` and `CLAUDE.md`.

---

## 👤 Author & Contact

<p align="center">
  <strong>Mohamed El Haddioui</strong> — Data Engineer · Cloud & Trend Intelligence
</p>

<p align="center">
  <a href="https://github.com/MOHAMED-EL-HADDIOUI/Zeitgeist"><img src="https://img.shields.io/badge/GitHub-MOHAMED--EL--HADDIOUI-181717?style=for-the-badge&logo=github" alt="GitHub"/></a>
  <a href="https://www.linkedin.com/in/mohamed-el-haddioui-ba8ba8170/"><img src="https://img.shields.io/badge/LinkedIn-Connect-0A66C2?style=for-the-badge&logo=linkedin" alt="LinkedIn"/></a>
  <a href="https://mohamedelhaddioui.netlify.app/"><img src="https://img.shields.io/badge/Portfolio-Visit-00C7B7?style=for-the-badge&logo=netlify&logoColor=white" alt="Portfolio"/></a>
  <a href="mailto:mohamedelhaddioui99@gmail.com"><img src="https://img.shields.io/badge/Email-mohamedelhaddioui99@gmail.com-D14836?style=for-the-badge&logo=gmail&logoColor=white" alt="Email"/></a>
</p>

<p align="center">
  <code><a href="https://github.com/MOHAMED-EL-HADDIOUI/Zeitgeist">github.com/MOHAMED-EL-HADDIOUI/Zeitgeist</a></code> ·
  <code><a href="https://www.linkedin.com/in/mohamed-el-haddioui-ba8ba8170/">linkedin.com/in/mohamed-el-haddioui</a></code> ·
  <code><a href="mailto:mohamedelhaddioui99@gmail.com">mohamedelhaddioui99@gmail.com</a></code> ·
  <code><a href="https://mohamedelhaddioui.netlify.app/">mohamedelhaddioui.netlify.app</a></code>
</p>

> Open to **data engineering / platform / analytics** roles. If Zeitgeist is useful, a ⭐ on GitHub helps a lot.

---

<p align="center"><sub>Built local-first. Ships cloud-ready. Cost guardrails by design. Narrative-lag is the product.</sub></p>
