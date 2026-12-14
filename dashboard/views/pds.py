"""Probabilistic data structures page (T24): Beesan's B5 evaluation of Bloom, Count-Min + Top-K and HLL.

Reads MongoDB `pds_metrics` (docs/CONTRACTS.md §4; parameters justified in §6). For each structure and
parameter value: what the parameters guarantee, what was measured against the exact baseline (Python set,
Counter, Spark countDistinct), and the memory of both.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from data import PDS, RATE_TOLERANCE, fmt_bytes, pds_accuracy, pds_title, read_pds
from shared import base_layout, db_name, get_db, ink

db = get_db()
K = ink()

st.title("Probabilistic data structures")
st.caption("Spark SQL batch B5 (MongoDB `pds_metrics`): each structure against its exact baseline, at three "
           "parameter values and three data scales. Parameters and formulas: CONTRACTS §6.")


@st.cache_data(ttl=600)
def pds_rows(db_key: str) -> pd.DataFrame:
    return read_pds(db)


df = pds_rows(db_name())
if df.empty:                              # an empty result may be cached from before the batch ran
    pds_rows.clear()
    df = pds_rows(db_name())
if df.empty:
    st.info("No `pds_metrics` rows yet. Run the batch: `PYTHONPATH=analytics python -m batch.run_all`.",
            icon=":material/info:")
    st.stop()

scales = sorted(df.scale.unique())
scale = st.segmented_control("Data scale", scales, default=max(scales), format_func=lambda s: f"{s}%",
                             help="Share of the 220 M station-hours used in the experiment") or max(scales)
acc = {s: pds_accuracy(df, s, scale) for s in PDS}


def at_default(structure: str):
    a = acc[structure]
    return None if a.empty else a.iloc[(a.param - PDS[structure][2]).abs().argmin()]


# ------------------------------------------------------------------ headline numbers -------
c1, c2, c3 = st.columns(3)
b, c, h = at_default("bloom"), at_default("cms"), at_default("hll")
if b is not None:
    c1.metric(f"Bloom false positives (p = {b.param:g})", f"{b.observed:.2%}", help="Target: p",
              delta=f"target {b.guarantee:.2%}", delta_color="off")
if c is not None:
    c2.metric(f"Count-Min mean error (ε = {c.param:g})", f"{c.observed:,.1f} counts",
              delta=f"bound ε·N = {c.guarantee:,.0f}", delta_color="off")
if h is not None:
    c3.metric(f"HLL relative error (rsd = {h.param:g})", f"{h.observed:.2%}",
              delta=f"target {h.guarantee:.0%}", delta_color="off")

# ------------------------------------------------------------------ guarantee vs measured --
st.markdown("#### Measured error against the guarantee")
st.caption("Hollow circle = what the parameter promises; filled dot = what was measured; a dot left of its "
           "circle is within it. Count-Min's ε·N is a hard bound; Bloom's p and HLL's rsd are expected values, "
           f"so up to {RATE_TOLERANCE:.0%} above them counts as sampling noise. Log scale.")


def dot_plot(a: pd.DataFrame, structure: str, pct: bool) -> go.Figure:
    _, key, _, _, g_label, o_label = PDS[structure]
    labels = [f"{key} = {p:g}" for p in a.param]
    fig = go.Figure()
    for (_, r), y in zip(a.iterrows(), labels):
        fig.add_scatter(x=[r.observed, r.guarantee], y=[y, y], mode="lines", showlegend=False,
                        line=dict(color=K["axis"], width=2), hoverinfo="skip")
    fmt = ".2%" if pct else ",.1f"
    fig.add_scatter(x=a.guarantee, y=labels, mode="markers", name=g_label,
                    marker=dict(size=12, color=K["surface"], line=dict(color=K["text_2"], width=2)),
                    hovertemplate=f"{g_label}: %{{x:{fmt}}}<extra></extra>")
    fig.add_scatter(x=a.observed, y=labels, mode="markers", name=o_label,
                    marker=dict(size=10, color=K["series"], line=dict(color=K["surface"], width=2)),
                    hovertemplate=f"{o_label}: %{{x:{fmt}}}<extra></extra>")
    base_layout(fig, K, height=230, showlegend=True,
                legend=dict(orientation="h", y=1.02, yanchor="bottom", x=0, font=dict(size=11)),
                margin=dict(t=48))
    lo, hi = min(a.observed.min(), a.guarantee.min()), max(a.observed.max(), a.guarantee.max())
    steps = (1,) if hi / lo > 30 else (1, 2, 5)              # wide ranges: one tick per decade
    ticks = [m * 10.0 ** e for e in range(-6, 7) for m in steps if lo / 1.5 <= m * 10.0 ** e <= hi * 1.5]
    fig.update_xaxes(type="log", tickvals=ticks, tickformat=".2~%" if pct else ",~s")
    fig.update_yaxes(autorange="reversed")
    return fig


for col, s in zip(st.columns(3), PDS):
    with col:
        st.markdown(f"**{pds_title(acc[s], s)}**")
        if not acc[s].empty:
            st.plotly_chart(dot_plot(acc[s], s, pct=s != "cms"), use_container_width=True, theme=None)

# ------------------------------------------------------------------ memory -----------------
rows = [(PDS[s][0].split(":")[0], r.mem_bytes_approx, r.mem_bytes_exact)
        for s in PDS if (r := at_default(s)) is not None]
mem = pd.DataFrame(rows, columns=["structure", "approx", "exact"])
if not mem.empty:
    best = mem.assign(r=mem.exact / mem.approx).sort_values("r", ascending=False).iloc[0]
    st.markdown(f"#### Memory: {best.structure} needs {best.exact / best.approx:,.0f}× less than the exact "
                "structure")
    st.caption("At the default parameters (CONTRACTS §6). HyperLogLog only wins when there are many distinct "
               "values; here there are 969 stations, so the exact set is small.")
    fig = go.Figure()
    for _, r in mem.iterrows():
        fig.add_scatter(x=[r.approx, r.exact], y=[r.structure] * 2, mode="lines", showlegend=False,
                        line=dict(color=K["axis"], width=2), hoverinfo="skip")
    for name, colkey, color in (("Probabilistic", "approx", K["series"]), ("Exact", "exact", K["series_2"])):
        # label each dot on its outer side, so the two labels of a row never overlap
        lower = (mem[colkey] <= mem[["approx", "exact"]].min(axis=1))
        fig.add_scatter(x=mem[colkey], y=mem.structure, mode="markers+text", name=name,
                        text=[fmt_bytes(v) for v in mem[colkey]],
                        textposition=["middle left" if lw else "middle right" for lw in lower],
                        textfont=dict(color=K["text_2"], size=11),
                        marker=dict(size=12, color=color, line=dict(color=K["surface"], width=2)),
                        hovertemplate=f"{name}: %{{text}}<extra>%{{y}}</extra>")
    base_layout(fig, K, height=260, showlegend=True,
                legend=dict(orientation="h", y=1.02, yanchor="bottom", x=0), margin=dict(t=40))
    lo, hi = mem[["approx", "exact"]].min().min(), mem[["approx", "exact"]].max().max()
    fig.update_xaxes(type="log", title_text="Memory (bytes, log scale)", tickformat="~s",
                     range=[np.log10(lo) - 0.5, np.log10(hi) + 0.5])     # room for the outer labels
    fig.update_yaxes(autorange="reversed")
    st.plotly_chart(fig, use_container_width=True, theme=None)

st.caption("Bloom and Count-Min are measured on up to 500,000 rows per scale; HyperLogLog on all rows of the "
           "scale (Spark `approx_count_distinct` against `countDistinct`).")

with st.expander("Table view"):
    t = df[df.scale == scale].copy()
    t["params"] = t.params.map(lambda p: ", ".join(f"{k}={v}" for k, v in p.items()))
    st.dataframe(t.drop(columns=["run_ts"], errors="ignore").sort_values(["structure", "params"]),
                 hide_index=True, use_container_width=True)
