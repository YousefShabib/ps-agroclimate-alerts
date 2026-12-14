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
