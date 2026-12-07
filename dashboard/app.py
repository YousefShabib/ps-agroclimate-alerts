"""Palestine Agro-Climate Alerts: dashboard v1 (T16, Streamlit).

Reads MongoDB only (docs/CONTRACTS.md §4): stations, alerts, window_aggregates.
Auto-refreshes every 5 s.

Run:
    streamlit run dashboard/app.py                          # real pipeline output (db mawsim)
    python dashboard/seed_dev_data.py && MONGO_DB=mawsim_dev streamlit run dashboard/app.py
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import pydeck as pdk
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
from data import (  # noqa: E402
    CLASS_COLOR, CLASS_LABEL, feed_table, map_points, mongo_db, name_governorates,
    read_alert_stats, read_alerts, read_frost_windows, read_latest_per_station, read_stations,
    stations_with_frost,
)

BLUE, ORANGE = "#257de0", "#f47230"          # categorical slots 1 and 2
TEXT_2 = "#666666"

st.set_page_config(page_title="Palestine Agro-Climate Alerts", layout="wide")


@st.cache_resource
def get_db():
    return mongo_db()


@st.cache_data(ttl=300)
def stations_df() -> pd.DataFrame:
    return read_stations(get_db())


def rgb_hex(c: tuple[int, int, int]) -> str:
    return "#%02x%02x%02x" % c


# ------------------------------------------------------------------ sidebar ----------------
db = get_db()
try:
    stations = stations_df()
except Exception as e:  # noqa: BLE001
    st.error(f"MongoDB is not reachable ({e}). Start it with `docker compose up -d`.")
    st.stop()
if stations.empty:
    st.warning("No stations in MongoDB. Run `python scripts/load_stations.py` first.")
    st.stop()

with st.sidebar:
    st.header("Filters")
    stream = st.radio("Stream", ["replay", "live"], horizontal=True,
                      help="replay = NASA POWER history; live = Open-Meteo now + forecast alerts")
    govs = (stations.drop_duplicates("gov_code").sort_values("gov_code")
            .set_index("gov_code")[["gov_name_en", "gov_name_ar"]])
    gov_sel = st.multiselect("Governorates", list(govs.index),
                             format_func=lambda g: f"{govs.loc[g, 'gov_name_en']} · {govs.loc[g, 'gov_name_ar']}",
                             placeholder="All 16 governorates")
    frost_stations = stations_with_frost(db, stream)
    if gov_sel:
        in_gov = set(stations[stations.gov_code.isin(gov_sel)].station_id)
        frost_stations = [s for s in frost_stations if s in in_gov]
    options = frost_stations or sorted(stations.station_id)
    station = st.selectbox("Station for the frost chart", options,
                           help="Stations with frost windows come first, most frost-hours first")
    auto = st.toggle("Auto-refresh every 5 s", value=True)
    st.caption(f"MongoDB database: `{os.getenv('MONGO_DB', 'mawsim')}`")

st.title("Palestine Agro-Climate Alerts")
st.caption("969 virtual stations on a 2.5 km grid · NASA POWER replay and Open-Meteo live · "
           "Kafka → Spark Structured Streaming → MongoDB")


# ------------------------------------------------------------------ live part --------------
@st.fragment(run_every=5 if auto else None)
def live(stream: str, gov_sel: list[str], station: str) -> None:
    gov = gov_sel or None
    stats = read_alert_stats(db, stream, gov)
    st_view = stations[stations.gov_code.isin(gov_sel)] if gov_sel else stations

    # headline numbers (exact counts from MongoDB)
    by_gov = name_governorates(stats["by_gov"], stations)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Alerts", f"{stats['total']:,}")
    c2.metric("Stations with an alert", f"{stats['stations']:,} / {len(st_view):,}")
    c3.metric("Latest alert window (UTC)", "—" if stats["latest_window"] is None
              else pd.Timestamp(stats["latest_window"]).strftime("%d %b %Y %H:%M"))
    c4.metric("Most affected governorate",
              "—" if by_gov.empty else f"{by_gov.iloc[0].gov_name_en} ({by_gov.iloc[0].stations} stations)")

    left, right = st.columns([3, 2])
    with left:
        pts = map_points(st_view, read_latest_per_station(db, stream, gov))
        n_alert = int((pts.cls != "none").sum())
        st.subheader(f"{n_alert:,} of {len(pts):,} stations have an active alert"
                     if n_alert else "No station has an alert yet")
        layer = pdk.Layer("ScatterplotLayer", data=pts, get_position="[lon, lat]",
                          get_fill_color="color", get_radius="radius", radius_units="'pixels'", stroked=True, get_line_color=[255, 255, 255],
                          line_width_min_pixels=0.5, pickable=True, opacity=0.85)
        view = pdk.ViewState(latitude=31.9, longitude=35.1, zoom=7.4)
        st.pydeck_chart(pdk.Deck(layers=[layer], initial_view_state=view, map_provider="carto",
                                 map_style="light", tooltip={
                                     "html": "<b>{station_id}</b> · {gov_name_en} · {elev_m} m<br/>"
                                             "Latest alert: <b>{alert}</b> {when}"}),
                        height=520)
        legend = " &nbsp; ".join(
            f"<span style='color:{rgb_hex(CLASS_COLOR[k])};font-size:18px'>●</span> {CLASS_LABEL[k]}"
            for k in ["frost", "heat", "water", "none"])
        st.markdown(f"<span style='color:{TEXT_2}'>{legend} &nbsp; · larger dot = more severe</span>",
                    unsafe_allow_html=True)

    with right:
        feed = feed_table(read_alerts(db, stream, gov, 50), stations, 50)
        st.subheader("Latest 50 alerts")
        st.dataframe(feed, hide_index=True, height=560, column_config={
            "created_ts": st.column_config.DatetimeColumn("Raised (UTC)", format="DD MMM HH:mm:ss"),
            "type": "Type", "severity": "Severity", "station_id": "Station", "gov_name_en": "Governorate",
            "window_start": st.column_config.DatetimeColumn("Window start", format="DD MMM YYYY HH:mm"),
            "window_end": st.column_config.DatetimeColumn("Window end", format="DD MMM YYYY HH:mm"),
            "value": st.column_config.NumberColumn("Value", format="%.1f"),
            "unit": "Unit", "threshold": "Threshold", "lead_h": "Lead (h)"})

    # frost windows for one station
    w = read_frost_windows(db, stream, station)
    if w.empty:
        st.info(f"No frost windows for {station} in the {stream} stream yet.")
        return
    top = w.loc[w.hours_below_0.idxmax()]
    name = stations.set_index("station_id").loc[station, "gov_name_en"]
    if top.hours_below_0 > 0:
        title = (f"{station} ({name}) had up to {top.hours_below_0:.0f} frost hours in one 12 h window, "
                 f"starting {pd.Timestamp(top.window_start):%d %b %Y %H:%M} UTC")
    else:
        title = f"{station} ({name}) had no hour below 0 °C"
    st.subheader(title)
    fig = go.Figure()
    fig.add_scatter(x=w.window_start, y=w.hours_below_0, name="hours below 0 °C",
                    mode="lines", line=dict(color=BLUE, width=2))
    fig.add_scatter(x=w.window_start, y=w.hours_below_m2, name="hours below −2 °C",
                    mode="lines", line=dict(color=ORANGE, width=2))
    fig.update_layout(height=320, margin=dict(l=10, r=10, t=10, b=10), hovermode="x unified",
                      legend=dict(orientation="h", y=1.08, x=0),
                      xaxis_title="12 h window start (UTC)",
                      yaxis_title="hours in the 12 h window", yaxis_range=[0, 12.5],
                      xaxis_showgrid=False)
    st.plotly_chart(fig, use_container_width=True)
    st.caption("Frost = at least 2 hours below 0 °C in a 12 h window (warning); severe frost = any hour "
               "below −2 °C (severe). Temperatures are elevation-corrected (t2m_corr). "
               "Source: MongoDB window_aggregates, metric frost12h.")


live(stream, gov_sel, station)
