"""Dashboard shaping and dev-data window semantics (no MongoDB, no Streamlit)."""
import json
import sys
from datetime import datetime, timezone

import pandas as pd

from conftest import ROOT

sys.path.insert(0, str(ROOT / "dashboard"))
from data import CLASS_COLOR, feed_table, map_points, name_governorates  # noqa: E402
from seed_dev_data import to_alert_docs, windows  # noqa: E402

STATIONS = pd.DataFrame({"station_id": ["S0001", "S0002", "S0003"], "lat": [32.5, 32.4, 31.5],
                         "lon": [35.2, 35.1, 35.0], "elev_m": [300.0, 800.0, 50.0],
                         "gov_code": ["PS0101", "PS0101", "PS0150"],
                         "gov_name_en": ["Jenin", "Jenin", "Hebron"], "gov_name_ar": ["جنين", "جنين", "الخليل"]})


def test_map_points_colour_by_latest_alert_and_json_safe():
    latest = pd.DataFrame({"station_id": ["S0001", "S0002"], "type": ["severe_frost", "heavy_rain"],
                           "severity": ["severe", "warning"],
                           "window_start": [pd.Timestamp("2022-01-17T19:00Z"), pd.Timestamp("2022-01-18T00:00Z")]})
    p = map_points(STATIONS, latest).set_index("station_id")
    assert p.loc["S0001", "color"] == list(CLASS_COLOR["frost"]) and p.loc["S0001", "radius"] == 6
    assert p.loc["S0002", "cls"] == "water"
    assert p.loc["S0003", "cls"] == "none" and p.loc["S0003", "alert"] == "none"
    json.dumps(p.reset_index().to_dict("records"), allow_nan=False)   # what pydeck sends


def test_feed_table_newest_first_with_names():
    alerts = pd.DataFrame({"station_id": ["S0001", "S0003"], "type": ["frost", "frost"],
                           "severity": ["warning", "warning"], "value": [3.0, 2.0], "unit": ["h", "h"],
                           "created_ts": [pd.Timestamp("2026-12-07T10:00Z"), pd.Timestamp("2026-12-07T11:00Z")]})
    f = feed_table(alerts, STATIONS, 50)
    assert list(f.station_id) == ["S0003", "S0001"] and list(f.gov_name_en) == ["Hebron", "Jenin"]
    assert feed_table(pd.DataFrame(), STATIONS).empty


def test_name_governorates():
    g = name_governorates(pd.DataFrame({"gov_code": ["PS0150"], "stations": [7]}), STATIONS)
    assert g.iloc[0].gov_name_en == "Hebron"


def test_dev_windows_match_spark_window_semantics():
    """A 12 h window [start, end) holds readings with start <= ts < end (ts = end of hour)."""
    ts = pd.date_range("2022-01-17T13:00Z", periods=24, freq="h")
    df = pd.DataFrame({"station_id": "S0001", "gov_code": "PS0101", "ts": ts,
                       "t2m_corr": [5.0] * 6 + [-1.0] * 3 + [-3.0] + [4.0] * 14, "precip": 0.0})
    w = windows(df, 12, "replay").reset_index(drop=True)
    row = w[w.window_start == pd.Timestamp("2022-01-17T13:00Z")].iloc[0]
    assert row.window_end == pd.Timestamp("2022-01-18T01:00Z")
    assert row.hours_below_0 == 4 and row.hours_below_m2 == 1 and row.n_readings == 12
    now = datetime(2026, 12, 7, tzinfo=timezone.utc)
    docs = to_alert_docs(w, "frost", "hours_below_0", 2, "warning", "h", 1, now)
    assert docs and all(d["_id"] == d["alert_id"] and d["_id"].startswith("frost|replay|S0001|")
                        for d in docs)
