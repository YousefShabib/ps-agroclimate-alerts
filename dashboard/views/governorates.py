"""Governorates page (T24): stations with alert hours per governorate and day, and each governorate's top 10.

Reads MongoDB `governorate_windows` (Ansam's Q4, docs/CONTRACTS.md §4): per governorate and local day,
the distinct active / alert stations counted with HyperLogLog (`approx_count_distinct`), and the top-10
stations by alert hours from a Count-Min Sketch. An alert hour is a frost (< 0 °C), heat (> 35 °C) or wet
(>= 1 mm) hour at a station (thresholds.yaml `governorate_alert_hours`).
"""
from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from data import (
    EVENT_LABEL, gov_daily_totals, gov_day, gov_day_options, gov_day_title, read_gov_windows, top10_table, top10_title,
)
from shared import auto_refresh, base_layout, get_db, gov_names, ink, stream

db = get_db()
NAMES = gov_names()

st.title("Governorates")
st.caption("Stations with at least one frost (< 0 °C), heat (> 35 °C) or wet (≥ 1 mm) hour per governorate "
           "and local day. Distinct stations are counted with **HyperLogLog**, the top 10 with a "
           "**Count-Min Sketch** (Spark query Q4, MongoDB `governorate_windows`).")


@st.fragment(run_every=auto_refresh())
def page(stream_name: str) -> None:
    K = ink()
    df = read_gov_windows(db, stream_name)
    if df.empty:
        st.info(f"No `governorate_windows` rows for the {stream_name} stream yet. Start Q4 "
                "(`./scripts/run_all.sh` starts it with Q1-Q3) and replay a few days.", icon=":material/info:")
        return

    opts, default = gov_day_options(df, stream_name)          # newest first
    hours = dict(zip(opts.day, opts.hours))
    c1, c2 = st.columns([1, 3])
    day = c1.selectbox("Local day", list(opts.day), index=default, key=f"gov_day_{stream_name}",
                       format_func=lambda d: f"{d:%a %d %b %Y}" + ("" if hours[d] >= 23 else f" ({hours[d]} h only)"),
                       help="00:00-24:00 Palestine time (UTC+2). A day the stream has not fully covered "
                            "shows its hours.")
    snap = gov_day(df, day, NAMES)
    rsd = snap.rsd.dropna().iloc[0] if "rsd" in snap and snap.rsd.notna().any() else None
    c2.markdown(
        f"<div style='padding-top:1.9rem;color:{K['text_2']}'>"
        f"{int(snap.alert_stations_hll.sum()):,} stations with alert hours of "
        f"{int(snap.active_stations_hll.sum()):,} reporting · {int(snap.n_readings.sum()):,} readings"
        + (f" · HLL relative error target {rsd:.0%}" if rsd else "") + "</div>", unsafe_allow_html=True)

    # ------------------------------------------------------------------ bars per governorate --
    st.markdown(f"**{gov_day_title(snap, day)}**")
    order = list(snap.name)[::-1]                         # most alert stations on top
    fig = go.Figure()
    fig.add_bar(y=snap.name, x=snap.active_stations_hll, orientation="h", name="Active stations",
                marker=dict(color=K["muted"], cornerradius=4), hoverinfo="skip")
    fig.add_bar(y=snap.name, x=snap.alert_stations_hll, orientation="h", name="With alert hours",
                marker=dict(color=K["series"], cornerradius=4),
                text=[f"{a:,.0f} / {b:,.0f}" for a, b in zip(snap.alert_stations_hll, snap.active_stations_hll)],
                textposition="outside", textfont=dict(color=K["text_2"], size=11), cliponaxis=False,
                customdata=snap[["active_stations_hll", "share", "n_readings"]].to_numpy(),
                hovertemplate=("<b>%{y}</b><br>%{x:,.0f} stations with alert hours"
                               "<br>of %{customdata[0]:,.0f} active (%{customdata[1]:.0%})"
                               "<br>%{customdata[2]:,.0f} readings<extra></extra>"))
    base_layout(fig, K, height=max(280, 24 * len(snap) + 90), barmode="overlay", bargap=0.3,
                yaxis=dict(categoryorder="array", categoryarray=order), showlegend=True,
                legend=dict(orientation="h", y=1.02, yanchor="bottom", x=0), margin=dict(l=8, r=60, t=40, b=8))
    fig.update_xaxes(title_text="Stations (HyperLogLog distinct count)", rangemode="tozero")
    st.plotly_chart(fig, use_container_width=True, theme=None)

    # ------------------------------------------------------------------ over days ------------
    tot = gov_daily_totals(df)
    tot = tot[tot.day.map(hours) >= 23] if stream_name == "replay" else tot     # cut partial edge days
    if len(tot) > 1:
        peak = tot.loc[tot.alert_stations.idxmax()]
        st.markdown(f"**Most stations with alert hours: {peak.day:%d %b %Y}, {int(peak.alert_stations):,} of "
                    f"{int(peak.active_stations):,}**")
        fig = go.Figure()
        fig.add_scatter(x=tot.day, y=tot.alert_stations, mode="lines+markers", name="With alert hours",
                        line=dict(color=K["series"], width=2), marker=dict(size=8, color=K["series"],
                                                                           line=dict(color=K["surface"], width=2)),
                        customdata=tot[["active_stations"]].to_numpy(),
                        hovertemplate="%{x|%d %b %Y}: %{y:,.0f} of %{customdata[0]:,.0f} stations<extra></extra>")
        sel = tot[tot.day == pd.Timestamp(day)]
        if not sel.empty:
            fig.add_scatter(x=sel.day, y=sel.alert_stations, mode="markers", showlegend=False, hoverinfo="skip",
                            marker=dict(size=13, color="rgba(0,0,0,0)", line=dict(color=K["series_2"], width=2)))
        base_layout(fig, K, height=240, showlegend=False, hovermode="x unified")
        fig.update_yaxes(title_text="Stations", rangemode="tozero", tickformat=",~s")
        # one tick per day for a short replay (plotly would otherwise tick every 12 h and repeat the date)
        fig.update_xaxes(tickformat="%d %b", dtick=86_400_000 if len(tot) <= 14 else None)
        st.plotly_chart(fig, use_container_width=True, theme=None)
        st.caption("The orange ring is the day chosen above. Every station belongs to one governorate, so the "
                   "governorate counts add up." + (" Days the replay covers only in part are left out."
                                                   if stream_name == "replay" else ""))

    # ------------------------------------------------------------------ top 10 ---------------
    gov = st.selectbox("Governorate for the top 10", list(snap.gov_code), index=0,
                       format_func=lambda c: NAMES.get(c, c), key=f"gov_top_{stream_name}",
                       help="Sorted by stations with alert hours on the chosen day")
    row = snap[snap.gov_code == gov].iloc[0]
    t = top10_table(row)
    st.markdown(f"**{top10_title(t, NAMES.get(gov, gov), day)}**")
    if t.empty:
        st.caption("No station in this governorate had a frost, heat or wet hour on this day.")
    else:
        has_exact = t.exact_hours.notna().any()
        show = t.assign(event_type=t.event_type.map(EVENT_LABEL).fillna(t.event_type))
        cols = ["rank", "station_id", "event_type", "est_hours"] + (["exact_hours"] if has_exact else [])
        st.dataframe(show[cols], hide_index=True, use_container_width=True, column_config={
            "rank": st.column_config.NumberColumn("#", width="small"),
            "station_id": "Station", "event_type": "Alert type",
            "est_hours": st.column_config.ProgressColumn(
                "Hours (Count-Min estimate)", format="%d", min_value=0, max_value=max(24, int(t.est_hours.max()))),
            "exact_hours": st.column_config.NumberColumn("Hours (exact, batch)", format="%d")})
        st.caption("A Count-Min Sketch can only overestimate a count, never underestimate it."
                   + ("" if has_exact else " Exact counts appear once Beesan's batch fills `top10_exact`."))

    with st.expander("Table view"):
        cols = {"name": "Governorate", "alert_stations_hll": "With alert hours (HLL)",
                "active_stations_hll": "Active (HLL)", "share": "Share", "n_readings": "Readings"}
        if snap.alert_stations_exact.notna().any():
            cols |= {"alert_stations_exact": "With alert hours (exact)", "active_stations_exact": "Active (exact)"}
        st.dataframe(snap[list(cols)].rename(columns=cols), hide_index=True, use_container_width=True,
                     column_config={"Share": st.column_config.NumberColumn(format="percent")})


page(stream())
