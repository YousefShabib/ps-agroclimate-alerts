"""Palestine Agro-Climate Alerts: dashboard (T16, T24, Streamlit).

Reads MongoDB only (docs/CONTRACTS.md §4). Pages:
    Alerts           map, latest alerts, frost windows                 (views/alerts.py)
    Governorates     stations with alert hours per governorate (HLL) and top 10 (CMS) (governorate_windows, Q4)
                     (views/governorates.py)
    Pipeline health  producer and Spark query metrics (pipeline_metrics) (views/health.py)
    Season vs normal cumulative rain against the 2001-2025 normal (season_vs_normal, batch B3) (views/season.py)
    Trends           Theil-Sen + Mann-Kendall per governorate (trends, batch B4) (views/trends.py)
    PDS              Bloom / Count-Min / HLL: guarantee vs measured, memory (pds_metrics, batch B5) (views/pds.py)
Auto-refreshes every 5 s.

Run:
    streamlit run dashboard/app.py                          # real pipeline output (db mawsim)
    python dashboard/seed_dev_data.py && MONGO_DB=mawsim_dev streamlit run dashboard/app.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
from shared import db_name, stations_df  # noqa: E402

st.set_page_config(page_title="Palestine Agro-Climate Alerts", layout="wide")

try:
    stations = stations_df()
except Exception as e:  # noqa: BLE001
    st.error(f"MongoDB is not reachable ({e}). Start it with `docker compose up -d`.")
    st.stop()
if stations.empty:
    st.warning("No stations in MongoDB. Run `python scripts/load_stations.py` first.")
    st.stop()

page = st.navigation([
    st.Page("views/alerts.py", title="Alerts", icon=":material/warning:", default=True),
    st.Page("views/governorates.py", title="Governorates", icon=":material/map:"),
    st.Page("views/health.py", title="Pipeline health", icon=":material/monitor_heart:"),
    st.Page("views/season.py", title="Season vs normal", icon=":material/water_drop:"),
    st.Page("views/trends.py", title="Trends", icon=":material/trending_up:"),
    st.Page("views/pds.py", title="Probabilistic structures", icon=":material/memory:"),
])
with st.sidebar:
    st.radio("Stream", ["replay", "live"], horizontal=True, key="stream",
             help="replay = NASA POWER history; live = Open-Meteo now + forecast")
    st.toggle("Auto-refresh every 5 s", value=True, key="auto")
    st.caption(f"MongoDB database: `{db_name()}`")
    st.divider()
page.run()
