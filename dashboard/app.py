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


@st.cache_data(show_spinner=False)
def _query(sql: str) -> pd.DataFrame:
    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    try:
        return con.sql(sql).df()
    finally:
        con.close()


st.set_page_config(page_title="Zeitgeist", page_icon="📡", layout="wide")
st.title("Zeitgeist — who is moving the story")

volume = _query(
    "select event_date, source_domain, event_count, total_articles, avg_tone "
    "from main_gold.gold_daily_source_volume order by event_date desc, event_count desc"
)
top = _query(
    "select event_date, domain, gdelt_mentions, rss_mentions, total_mentions "
    "from main_gold.gold_top_domains order by event_date desc, total_mentions desc"
)

if volume.empty:
    st.warning("No gold data yet - run `zeitgeist ingest` then `zeitgeist dbt`.")
    st.stop()

date = st.selectbox("Event date", sorted(volume["event_date"].unique(), reverse=True))

c1, c2 = st.columns(2)
with c1:
    day_volume = volume[volume["event_date"] == date].nlargest(15, "event_count")
    st.subheader("Top sources by event count")
    st.bar_chart(day_volume.set_index("source_domain")["event_count"])
with c2:
    day_top = top[top["event_date"] == date].nlargest(15, "total_mentions")
    st.subheader("Most-mentioned domains (GDELT + RSS)")
    st.bar_chart(day_top.set_index("domain")["total_mentions"])

st.subheader("Daily source volume")
st.dataframe(volume, use_container_width=True)
