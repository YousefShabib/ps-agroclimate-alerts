"""Season vs normal page (T24): cumulative rainfall of a season against its 2001-2025 normal.

Reads MongoDB `season_vs_normal` (Beesan's batch B3, docs/CONTRACTS.md §4): for every governorate and
day of the agricultural season (day 1 = 1 Sep), the season's cumulative rain and the 20th percentile,
median and 80th percentile of the same day over the baseline seasons.
"""
from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from data import (
    curve_title, doy_to_date, read_season_curves, read_seasons, season_snapshot, season_title,
)
from shared import SERIOUS, base_layout, db_name, get_db, gov_names, ink

db = get_db()
K = ink()
NAMES = gov_names()

st.title("Season vs normal")
st.caption("Cumulative rainfall since 1 September against the same day in the 2001-02 to 2024-25 seasons "
           "(Spark SQL batch B3, MongoDB `season_vs_normal`). **Dry** = below the 20th percentile.")


@st.cache_data(ttl=600)
def seasons(db_key: str) -> list[str]:
    return read_seasons(db)


@st.cache_data(ttl=600)
def curves_for(db_key: str, season: str) -> pd.DataFrame:
    return read_season_curves(db, season)


all_seasons = seasons(db_name())
if not all_seasons:                      # an empty result may be cached from before the batch ran
    seasons.clear()
    all_seasons = seasons(db_name())
if not all_seasons:
    st.info("No `season_vs_normal` rows yet. Run the batch: `PYTHONPATH=analytics python -m batch.run_all` "
            "(or `./scripts/run_all.sh --smoke --batch` for the sample).", icon=":material/info:")
    st.stop()

c1, c2 = st.columns([1, 3])
season = c1.selectbox("Season", all_seasons, index=0, help="Agricultural season, 1 Sep to 31 Aug")
curves = curves_for(db_name(), season)
last_doy = int(curves.day_of_season.max())
first_day, last_day = doy_to_date(season, 1).date(), doy_to_date(season, last_doy).date()
as_of = c2.slider("As of", min_value=first_day, max_value=last_day, value=last_day, format="DD MMM YYYY")
doy = (pd.Timestamp(as_of) - pd.Timestamp(first_day)).days + 1

snap = season_snapshot(curves, doy)
snap["name"] = snap.gov_code.map(NAMES).fillna(snap.gov_code)

# ------------------------------------------------------------------ governorates -----------
st.markdown(f"**{season_title(snap, NAMES, season, doy)}**")
bars = snap.dropna(subset=["pct_of_median"])
if bars.empty:
    st.caption("The normal median is still 0 mm on this day for every governorate, so there is nothing to "
               "compare yet. Move the date later in the season.")
else:
    fig = go.Figure()
    for dry, label, color in ((False, "Normal or wetter", K["series"]),
                              (True, "▼ Dry: below 20th percentile", SERIOUS)):
        b = bars[bars.below_p20 == dry]
        if b.empty:
            continue
        fig.add_bar(
            y=b.name, x=b.pct_of_median, orientation="h", name=label, marker=dict(color=color, cornerradius=4),
            text=["▼ dry" if dry else "" for _ in range(len(b))], textposition="outside",
            textfont=dict(color=K["text_2"]),
            customdata=b[["cum_rain_mm", "median", "p20", "p80"]].to_numpy(),
            hovertemplate=("<b>%{y}</b><br>%{x:.0f}% of normal<br>%{customdata[0]:,.0f} mm so far"
                           "<br>median %{customdata[1]:,.0f} mm · normal range %{customdata[2]:,.0f}"
                           "-%{customdata[3]:,.0f} mm<extra></extra>"))
    fig.add_vline(x=100, line=dict(color=K["text_2"], width=1, dash="dot"),
                  annotation=dict(text="normal (median)", font=dict(color=K["text_2"], size=11)),
                  annotation_position="top")
    base_layout(fig, K, height=max(260, 26 * len(bars) + 90), bargap=0.25,
                yaxis=dict(categoryorder="array", categoryarray=list(bars.name)[::-1]),
                showlegend=True, legend=dict(orientation="h", y=1.02, yanchor="bottom", x=0),
                margin=dict(l=8, r=40, t=40, b=8))
    fig.update_xaxes(title_text="Rain so far, % of the normal median", ticksuffix="%")
    st.plotly_chart(fig, use_container_width=True, theme=None)
    missing = len(snap) - len(bars)
    if missing:
        st.caption(f"{missing} governorate(s) left out: their normal median is 0 mm on this day.")

# ------------------------------------------------------------------ one governorate --------
codes = list(snap.gov_code)                      # driest first
gov = st.selectbox("Governorate", codes, index=0, format_func=lambda c: NAMES.get(c, c),
                   help="Sorted driest first on the chosen day")
c = curves[curves.gov_code == gov].copy()
c["date"] = doy_to_date(season, c.day_of_season)
seen = c[c.day_of_season <= doy]
# The normal band is the same for every season (B3 percentiles per day of season). For a season still in
# progress, take it from the newest complete season, so the band runs to 31 Aug.
band = c
if last_doy < 365:
    for other in all_seasons:
        oc = curves_for(db_name(), other)
        if not oc.empty and oc.day_of_season.max() >= 365:
            band = oc[oc.gov_code == gov].copy()
            band["date"] = doy_to_date(season, band.day_of_season)
            break

st.markdown(f"**{curve_title(c, NAMES.get(gov, gov), season, doy)}**")
fig = go.Figure()
fig.add_scatter(x=band.date, y=band.p80, mode="lines", line=dict(width=0), hoverinfo="skip", showlegend=False)
fig.add_scatter(x=band.date, y=band.p20, mode="lines", line=dict(width=0), fill="tonexty", fillcolor=K["band"],
                name="Normal range (20th-80th percentile)", hoverinfo="skip")
fig.add_scatter(x=band.date, y=band["median"], mode="lines", name="Normal (median)",
                line=dict(color=K["text_2"], width=1.5, dash="dash"),
                hovertemplate="median %{y:,.0f} mm<extra></extra>")
fig.add_scatter(x=seen.date, y=seen.cum_rain_mm, mode="lines", name=season,
                line=dict(color=K["series"], width=2.5),
                hovertemplate=f"{season}: %{{y:,.0f}} mm<extra></extra>")
# direct labels at the right end instead of a legend
end = band.iloc[-1]
labels = [(end.p80, "80th pct", K["text_2"]), (end["median"], "median", K["text_2"]),
          (end.p20, "20th pct", K["text_2"])]
if not seen.empty:
    labels.append((seen.cum_rain_mm.iloc[-1], season, K["series"]))
    fig.add_scatter(x=[seen.date.iloc[-1]], y=[seen.cum_rain_mm.iloc[-1]], mode="markers", showlegend=False,
                    marker=dict(size=8, color=K["series"], line=dict(color=K["surface"], width=2)),
                    hoverinfo="skip")
for y, text, color in labels:
    x = seen.date.iloc[-1] if text == season else end.date
    fig.add_annotation(x=x, y=y, text=text, showarrow=False, xanchor="left", xshift=8,
                       font=dict(color=color, size=11))
base_layout(fig, K, height=380, showlegend=False, hovermode="x unified", margin=dict(l=8, r=70, t=12, b=8))
fig.update_yaxes(title_text="Cumulative rain since 1 Sep (mm)", tickformat=",~s", rangemode="tozero")
fig.update_xaxes(tickformat="%b", dtick="M1", ticklabelmode="period")
st.plotly_chart(fig, use_container_width=True, theme=None)

with st.expander("Table view"):
    st.dataframe(
        snap[["name", "cum_rain_mm", "p20", "median", "p80", "pct_of_median", "below_p20"]].rename(columns={
            "name": "Governorate", "cum_rain_mm": "Rain so far (mm)", "p20": "20th pct (mm)",
            "median": "Median (mm)", "p80": "80th pct (mm)", "pct_of_median": "% of median",
            "below_p20": "Dry"}),
        hide_index=True, use_container_width=True,
        column_config={"% of median": st.column_config.NumberColumn(format="%.0f%%")})
