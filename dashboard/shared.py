"""Objects shared by every dashboard page (one MongoDB client, cached station table)."""
from __future__ import annotations

import os

import pandas as pd
import streamlit as st

from data import mongo_db, read_stations


@st.cache_resource
def get_db():
    return mongo_db()


@st.cache_data(ttl=300)
def stations_df() -> pd.DataFrame:
    return read_stations(get_db())


def db_name() -> str:
    return os.getenv("MONGO_DB", "mawsim")


def stream() -> str:
    return st.session_state.get("stream", "replay")


def auto_refresh() -> int | None:
    return 5 if st.session_state.get("auto", True) else None


# chart inks per theme (dataviz reference palette)
INK = {False: dict(surface="#ffffff", text_2="#666666", grid="#e7e7e7", axis="#c2c2c2", series="#257de0",
                   series_2="#f47230", band="rgba(37,125,224,0.16)", muted="#b6d5f8"),
       True: dict(surface="#191919", text_2="#9c9c9c", grid="#303030", axis="#474747", series="#338ced",
                  series_2="#e76624", band="rgba(51,140,237,0.22)", muted="#1b4a80")}
SERIOUS = "#f18a59"    # reserved status colour (always with an icon and a label)


def dark() -> bool:
    return getattr(st.context.theme, "type", "light") == "dark"


def ink() -> dict:
    return INK[dark()]


def gov_names() -> dict:
    """gov_code -> English name, from the stations collection."""
    s = stations_df()
    return dict(zip(s.gov_code, s.gov_name_en)) if not s.empty else {}


def base_layout(fig, k: dict, height: int, **kw) -> None:
    """Shared Plotly layout: recessive grid/axes, theme surface, hover read-outs."""
    margin = dict(l=8, r=8, t=12, b=8) | kw.pop("margin", {})
    fig.update_layout(height=height, template=None, paper_bgcolor=k["surface"], plot_bgcolor=k["surface"],
                      font=dict(color=k["text_2"], size=12), margin=margin, hoverlabel=dict(font_size=12), **kw)
    fig.update_xaxes(gridcolor=k["grid"], linecolor=k["axis"], zeroline=False, automargin=True)
    fig.update_yaxes(gridcolor=k["grid"], linecolor=k["axis"], zeroline=False, automargin=True)
