"""Streamlit dashboard over the dbt gold tables.

DuckDB is single-writer: dbt owns the file, so this app opens it READ-ONLY.
Run:  streamlit run dashboard/app.py
"""

import os
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

# Portable default (~/zeitgeist-data) — no dev-specific absolute path. Override
# via env var (documented in .env.example) for any other location.
DUCKDB_PATH = os.environ.get(
    "ZEITGEIST_DUCKDB_PATH",
    str(Path.home() / "zeitgeist-data" / "dbt" / "zeitgeist.duckdb"),
)

# Gold data only changes when the pipeline runs; a 10-minute TTL keeps charts
# fresh across sessions without re-hitting DuckDB on every rerun.
CACHE_TTL_SECONDS = 600


def _friendly_db_error(exc: Exception) -> str:
    if not Path(DUCKDB_PATH).exists():
        return (
            f"DuckDB database not found at `{DUCKDB_PATH}`.\n\n"
            "Build it first:\n"
            "```\n"
            "zeitgeist ingest\n"
            "zeitgeist dbt\n"
            "```"
        )
    return (
        f"Could not read the gold layer from `{DUCKDB_PATH}`: {exc}\n\n"
        "The file may be locked by a concurrent `zeitgeist dbt` build — "
        "wait for it to finish and rerun."
    )


@st.cache_data(show_spinner="Querying gold tables…", ttl=CACHE_TTL_SECONDS)
def _query(sql: str) -> pd.DataFrame:
    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    try:
        return con.sql(sql).df()
    finally:
        con.close()


st.set_page_config(page_title="Zeitgeist", page_icon="📡", layout="wide")
st.title("Zeitgeist — who is moving the story")

with st.sidebar:
    st.header("Pipeline status")
    try:
        last = _query(
            "select max(ingested_at) as last_ingest from main_silver.silver_gdelt_events"
        )
        ts = last["last_ingest"][0]
        st.metric(
            "Last ingest",
            ts.strftime("%Y-%m-%d %H:%M UTC") if ts is not None else "never",
        )
    except duckdb.Error:
        st.caption("Freshness unknown until the first dbt build.")
    st.divider()
    st.caption(
        "Refresh data with:\n\n"
        "```\n"
        "zeitgeist pipeline\n"
        "```\n\n"
        "Charts update automatically within ~10 minutes of a build."
    )
    with st.expander("What am I looking at?"):
        st.markdown(
            "- **Event count** — GDELT news events per outlet per day.\n"
            "- **Mentions** — how often a domain appears across GDELT + RSS.\n"
            "- **Avg tone** — mean GDELT Goldstein-tone (−10 conflict … +10 cooperation).\n\n"
            "Narrative-lag (news vs social) arrives in Phase 3."
        )

try:
    volume = _query(
        "select event_date, source_domain, event_count, total_articles, avg_tone "
        "from main_gold.gold_daily_source_volume order by event_date desc, event_count desc"
    )
    top = _query(
        "select event_date, domain, gdelt_mentions, rss_mentions, total_mentions "
        "from main_gold.gold_top_domains order by event_date desc, total_mentions desc"
    )
except duckdb.Error as exc:
    st.error(_friendly_db_error(exc))
    st.stop()

if volume.empty:
    st.warning("No gold data yet - run `zeitgeist ingest` then `zeitgeist dbt`.")
    st.stop()

date = st.selectbox("Event date", sorted(volume["event_date"].unique(), reverse=True))

day_volume = volume[volume["event_date"] == date].nlargest(15, "event_count")
day_top = top[top["event_date"] == date].nlargest(15, "total_mentions")

c1, c2 = st.columns(2)
with c1:
    st.subheader("Top sources by event count")
    st.caption("GDELT events per outlet on the selected date.")
    st.bar_chart(
        day_volume.set_index("source_domain")["event_count"],
        use_container_width=True,
    )
with c2:
    st.subheader("Most-mentioned domains (GDELT + RSS)")
    st.caption("How often each domain appears across both streams that day.")
    st.bar_chart(
        day_top.set_index("domain")["total_mentions"],
        use_container_width=True,
    )

st.subheader(f"Daily source volume — {date}")
day_table = volume[volume["event_date"] == date]
st.dataframe(day_table.head(500), use_container_width=True)
if len(day_table) > 500:
    st.caption(f"Showing 500 of {len(day_table)} rows for {date}.")
