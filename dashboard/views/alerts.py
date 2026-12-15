"""Alerts page (T16): headline numbers, station map, latest 50 alerts, frost-window chart."""
from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import pydeck as pdk
import streamlit as st

from data import (
    CLASS_COLOR, CLASS_LABEL, feed_table, map_points, name_governorates, read_alert_stats, read_alerts,
    read_frost_windows, read_latest_per_station, stations_with_frost,
)
from locate import GRID_KM, TOWNS, location_from_gps, location_summary, nearest_station, town_label
from shared import auto_refresh, get_db, stations_df

BLUE, ORANGE = "#257de0", "#f47230"          # categorical slots 1 and 2
TEXT_2 = "#666666"

db = get_db()
stations = stations_df()
stream = st.session_state.get("stream", "replay")


def rgb_hex(c: tuple[int, int, int]) -> str:
    return "#%02x%02x%02x" % c


# ------------------------------------------------------------------ my location (state) ----
# Widget values can only be changed before the widget is drawn, so changes asked for later in a run
# (GPS answer, town choice) are parked in "loc_pending" and applied here, at the top of the next run.
for k, v in st.session_state.pop("loc_pending", {}).items():
    st.session_state[k] = v


def set_location(lat: float, lon: float, label: str, source: str, accuracy_m: float | None = None) -> None:
    near, km = nearest_station(stations, lat, lon)
    st.session_state.my_loc = {"lat": lat, "lon": lon, "label": label, "source": source,
                               "accuracy_m": accuracy_m, "station_id": near.station_id, "km": km}
    st.session_state.loc_pending = {"frost_station": near.station_id,
                                    **({"my_town": None} if source == "gps" else {})}


def on_town() -> None:
    lab = st.session_state.get("my_town")
    if lab is None:
        return
    t = next(x for x in TOWNS if town_label(x) == lab)
    set_location(t[2], t[3], town_label(t), "town")


def clear_location() -> None:
    st.session_state.pop("my_loc", None)
    st.session_state.loc_pending = {"my_town": None}


my_loc = st.session_state.get("my_loc")

with st.sidebar:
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
    if my_loc and my_loc["station_id"] not in options:
        options = [my_loc["station_id"], *options]          # the user's nearest station is always offered
    if st.session_state.get("frost_station") not in options:
        st.session_state.pop("frost_station", None)
    station = st.selectbox("Station for the frost chart", options, key="frost_station",
                           help="Stations with frost windows come first, most frost-hours first. "
                                "Choosing your location selects your nearest station.")

st.title("Palestine Agro-Climate Alerts")
st.caption("969 virtual stations on a 2.5 km grid · NASA POWER replay and Open-Meteo live · "
           "Kafka → Spark Structured Streaming → MongoDB")

# ------------------------------------------------------------------ my location (widgets) --
c1, c2, c3 = st.columns([1.3, 2.2, 3], vertical_alignment="bottom")
if c1.button("📍 Use my location", use_container_width=True,
             help="Your browser asks for permission; the position never leaves this page."):
    st.session_state.gps_wait = True
    st.session_state.gps_n = st.session_state.get("gps_n", 0) + 1
    st.session_state.pop("gps_err", None)
c2.selectbox("…or choose your town", [None] + [town_label(t) for t in TOWNS], key="my_town", on_change=on_town,
             format_func=lambda x: "Choose a town · اختر بلدك" if x is None else x)
if my_loc:
    c3.button("✕ Clear location", on_click=clear_location)
if st.session_state.get("gps_wait"):
    from streamlit_js_eval import get_geolocation   # browser Geolocation API (navigator.geolocation)

    loc, err = location_from_gps(get_geolocation(component_key=f"gps_{st.session_state.gps_n}"))
    if err or loc:
        st.session_state.gps_wait = False
        if err:
            st.session_state.gps_err = err
        else:
            acc = loc["accuracy_m"]
            set_location(loc["lat"], loc["lon"], "My location (GPS" + (f", ±{acc:,.0f} m)" if acc else ")"),
                         "gps", acc)
        st.rerun()
    else:
        c3.caption("Waiting for the browser to share your position…")
if st.session_state.get("gps_err"):
    st.warning(f"Could not get your position: {st.session_state.gps_err}. Choose your town instead.",
               icon=":material/location_off:")


# ------------------------------------------------------------------ live part --------------
ALERT_NAME = {"frost": "Frost", "severe_frost": "Severe frost", "heat": "Heat", "heavy_rain": "Heavy rain",
              "dry_spell": "Dry spell", "sowing_window_open": "Sowing window open",
              "forecast_frost": "Frost forecast", "forecast_severe_frost": "Severe frost forecast",
              "forecast_heat": "Heat forecast", "forecast_heavy_rain": "Heavy rain forecast"}


def location_card(my_loc: dict, latest: pd.DataFrame) -> None:
    """Nearest station to the user, its distance and its latest alert."""
    near = stations[stations.station_id == my_loc["station_id"]].iloc[0]
    s = location_summary(my_loc["label"], near, my_loc["km"], latest)
    with st.container(border=True):
        if s["outside"]:
            st.markdown(f"📍 **{s['label']}** is {s['km']:,.0f} km from the nearest station: outside the "
                        "Palestine station grid, so there is no local alert.")
            return
        head = (f"📍 **{s['label']}** · nearest station **{s['station_id']}**, {s['km']:.1f} km away "
                f"in {s['gov']}, elevation {s['elev_m']:,.0f} m")
        if s["alert"]:
            a = s["alert"]
            sev = {"severe": "🔴", "warning": "🟠"}.get(a["severity"], "🔵")
            when = "" if pd.isna(a["window_start"]) else f", window from {pd.Timestamp(a['window_start']):%d %b %Y %H:%M} UTC"
            body = f"{sev} Latest alert here: **{ALERT_NAME.get(a['type'], a['type'])}** ({a['severity']}{when})"
        else:
            body = "🟢 No alert at this station in this stream."
        st.markdown(f"{head}  \n{body}")
        if my_loc.get("accuracy_m") and my_loc["accuracy_m"] > GRID_KM * 1000:
            st.caption(f"Your browser's position is only accurate to ±{my_loc['accuracy_m'] / 1000:,.1f} km "
                       "(Wi-Fi based); choose your town for a better match.")


@st.fragment(run_every=auto_refresh())
def live(stream: str, gov_sel: list[str], station: str, my_loc: dict | None) -> None:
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

    latest = read_latest_per_station(db, stream, gov)
    if my_loc:
        location_card(my_loc, latest if not gov_sel else read_latest_per_station(db, stream, None))

    left, right = st.columns([3, 2])
    with left:
        pts = map_points(st_view, latest)
        n_alert = int((pts.cls != "none").sum())
        st.subheader(f"{n_alert:,} of {len(pts):,} stations have an active alert"
                     if n_alert else "No station has an alert yet")
        layer = pdk.Layer("ScatterplotLayer", data=pts, get_position="[lon, lat]",
                          get_fill_color="color", get_radius="radius", radius_units="'pixels'", stroked=True, get_line_color=[255, 255, 255],
                          line_width_min_pixels=0.5, pickable=True, opacity=0.85)
        layers = [layer]
        if my_loc:
            near = stations[stations.station_id == my_loc["station_id"]]
            layers += [
                pdk.Layer("ScatterplotLayer", data=near, get_position="[lon, lat]", get_radius=11,
                          radius_units="'pixels'", filled=False, stroked=True, get_line_color=[244, 114, 48],
                          line_width_min_pixels=2.5),
                pdk.Layer("ScatterplotLayer", data=pd.DataFrame([my_loc]), get_position="[lon, lat]",
                          get_radius=7, radius_units="'pixels'", get_fill_color=[26, 26, 26], stroked=True,
                          get_line_color=[255, 255, 255], line_width_min_pixels=2, pickable=False),
            ]
            view = pdk.ViewState(latitude=my_loc["lat"], longitude=my_loc["lon"], zoom=10.5)
        else:
            view = pdk.ViewState(latitude=31.9, longitude=35.1, zoom=7.4)
        st.pydeck_chart(pdk.Deck(layers=layers, initial_view_state=view, map_provider="carto",
                                 map_style="light", tooltip={
                                     "html": "<b>{station_id}</b> · {gov_name_en} · {elev_m} m<br/>"
                                             "Latest alert: <b>{alert}</b> {when}"}),
                        height=520)
        legend = " &nbsp; ".join(
            f"<span style='color:{rgb_hex(CLASS_COLOR[k])};font-size:18px'>●</span> {CLASS_LABEL[k]}"
            for k in ["frost", "heat", "water", "none"])
        mine = (" &nbsp; · <span style='font-size:16px'>⬤</span> you, "
                "<span style='color:#f47230;font-size:16px'>◯</span> your nearest station") if my_loc else ""
        st.markdown(f"<span style='color:{TEXT_2}'>{legend} &nbsp; · larger dot = more severe{mine}</span>",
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


live(stream, gov_sel, station, my_loc)
