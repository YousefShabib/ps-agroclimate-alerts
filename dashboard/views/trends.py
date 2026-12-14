"""Trends page (T24): 2001-02 to 2024-25 trends of five seasonal agro-climate metrics per governorate.

Reads MongoDB `trends` (Beesan's batch B4, docs/CONTRACTS.md §4): per governorate and metric, the
Mann-Kendall test (S, Z, two-sided p) and the Theil-Sen slope per decade, plus the seasonal series.
"""
from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from data import SIGNIFICANT_P, TREND_METRICS, read_trends, sen_line, trend_series, trend_title, trends_title
from shared import base_layout, db_name, get_db, gov_names, ink

db = get_db()
K = ink()
NAMES = gov_names()

st.title("Trends")
st.caption("Change per decade over the 2001-02 to 2024-25 seasons: Theil-Sen slope, with the Mann-Kendall "
           f"test for significance (p < {SIGNIFICANT_P}). Spark SQL batch B4, MongoDB `trends`; values are "
           "the governorate mean of its stations.")


@st.cache_data(ttl=600)
def trends_for(db_key: str, metric: str) -> pd.DataFrame:
    return read_trends(db, metric)


metric = st.segmented_control("Metric", list(TREND_METRICS), default="season_rain_mm",
                              format_func=lambda m: TREND_METRICS[m][0]) or "season_rain_mm"
label, unit, per_dec = TREND_METRICS[metric]
t = trends_for(db_name(), metric)
if t.empty:                              # an empty result may be cached from before the batch ran
    trends_for.clear()
    t = trends_for(db_name(), metric)
if t.empty:
    st.info("No `trends` rows yet. Run the batch: `PYTHONPATH=analytics python -m batch.run_all`.",
            icon=":material/info:")
    st.stop()
t["name"] = t.scope_id.map(NAMES).fillna(t.scope_id)
if t.n_seasons.max() < 3:
    st.warning(f"Only {t.n_seasons.max()} season(s) in the data, so no trend can be measured. This is the "
               "sample run; the full batch gives 24 seasons.", icon=":material/info:")

# ------------------------------------------------------------------ all governorates -------
st.markdown(f"**{trends_title(t, NAMES, metric)}**")
fig = go.Figure()
for sig, name, style in ((True, f"Significant (p < {SIGNIFICANT_P})", dict(color=K["series"])),
                         (False, "Not significant",
                          dict(color=K["muted"], pattern=dict(shape="/", fgcolor=K["series"], size=6)))):
    b = t[t.significant == sig]
    if b.empty:
        continue
    fig.add_bar(y=b.name, x=b.sen_slope_per_decade, orientation="h", name=name,
                marker=dict(cornerradius=4, **style), cliponaxis=False,
                text=[f"{v:+,.1f}" if sig else "" for v in b.sen_slope_per_decade], textposition="outside",
                textfont=dict(color=K["text_2"]),
                customdata=b[["mk_p", "n_seasons"]].to_numpy(),
                hovertemplate=(f"<b>%{{y}}</b><br>%{{x:+,.2f}} {per_dec}<br>Mann-Kendall p = %{{customdata[0]:.3f}}"
                               "<br>%{customdata[1]} seasons<extra></extra>"))
fig.add_vline(x=0, line=dict(color=K["axis"], width=1))
base_layout(fig, K, height=max(260, 26 * len(t) + 90), bargap=0.25,
            yaxis=dict(categoryorder="array", categoryarray=list(t.name)),
            showlegend=True, legend=dict(orientation="h", y=1.02, yanchor="bottom", x=0), margin=dict(l=8, r=40, t=40, b=8))
lim = max(t.sen_slope_per_decade.abs().max(), 1e-9) * 1.18      # room for the value labels
fig.update_xaxes(title_text=f"Theil-Sen slope ({per_dec})", range=[-lim if t.sen_slope_per_decade.min() < 0 else 0,
                                                                   lim if t.sen_slope_per_decade.max() > 0 else 0])
st.plotly_chart(fig, use_container_width=True, theme=None)

# ------------------------------------------------------------------ one governorate --------
order = list(t.assign(a=t.sen_slope_per_decade.abs() * t.significant.map({True: 1e6, False: 1}))
             .sort_values("a", ascending=False).scope_id)              # significant and steep first
gov = st.selectbox("Governorate", order, index=0, format_func=lambda c: NAMES.get(c, c),
                   help="Significant and steepest trends first")
row = t[t.scope_id == gov].iloc[0]
s = trend_series(row.series)
st.markdown(f"**{trend_title(row, NAMES.get(gov, gov), metric)}**")
fig = go.Figure()
fig.add_scatter(x=s.season, y=s.value, mode="lines+markers", name=label,
                line=dict(color=K["axis"], width=1),
                marker=dict(size=8, color=K["series"], line=dict(color=K["surface"], width=2)),
                hovertemplate=f"%{{x}}: %{{y:,.1f}} {unit}<extra></extra>")
if len(s) >= 3:
    line = sen_line(s, row.sen_slope_per_decade)
    fig.add_scatter(x=s.season, y=line, mode="lines", name="Theil-Sen trend",
                    line=dict(color=K["series_2"], width=2, dash="solid" if row.mk_p < SIGNIFICANT_P else "dash"),
                    hovertemplate=f"trend %{{y:,.1f}} {unit}<extra></extra>")
    fig.add_annotation(x=s.season.iloc[-1], y=line.iloc[-1], text="trend", showarrow=False, xanchor="left",
                       xshift=8, font=dict(color=K["series_2"], size=11))
base_layout(fig, K, height=360, showlegend=False, hovermode="x unified", margin=dict(l=8, r=60, t=12, b=8))
fig.update_yaxes(title_text=f"{label} ({unit})", tickformat=",~s")
fig.update_xaxes(type="category", tickangle=-45)   # "2001-02" is a season, not February 2001
st.plotly_chart(fig, use_container_width=True, theme=None)
st.caption("Dots: one value per season. Line: Theil-Sen trend (solid = significant, dashed = not significant).")

with st.expander("Table view"):
    st.dataframe(
        t[["name", "sen_slope_per_decade", "mk_p", "mk_z", "mk_s", "n_seasons", "significant"]].rename(columns={
            "name": "Governorate", "sen_slope_per_decade": f"Slope ({per_dec})", "mk_p": "p",
            "mk_z": "Z", "mk_s": "S", "n_seasons": "Seasons", "significant": "Significant"}),
        hide_index=True, use_container_width=True)
