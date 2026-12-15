"""Governorates page shaping (T24, Q4 output): no MongoDB, no Streamlit."""
import sys

import pandas as pd

from conftest import ROOT

sys.path.insert(0, str(ROOT / "dashboard"))
from data import (  # noqa: E402
    gov_daily_totals, gov_day, gov_day_options, gov_day_title, local_day, top10_table, top10_title,
)

NAMES = {"PS0101": "Jenin", "PS0115": "Hebron", "PS0130": "Jericho"}


def windows(rows):
    df = pd.DataFrame(rows, columns=["gov_code", "window_start", "active_stations_hll", "alert_stations_hll",
                                     "n_readings"])
    df["window_start"] = pd.to_datetime(df.window_start, utc=True)
    df["day"] = local_day(df.window_start)
    return df


DF = windows([
    ("PS0101", "2022-01-17T22:00:00Z", 90, 12, 2160),
    ("PS0115", "2022-01-17T22:00:00Z", 140, 120, 3360),
    ("PS0130", "2022-01-17T22:00:00Z", 30, 0, 720),
    ("PS0101", "2022-01-16T22:00:00Z", 90, 40, 2160),
    ("PS0115", "2022-01-16T22:00:00Z", 140, 140, 3360),
])


def test_window_start_22utc_is_the_next_local_day():
    assert list(local_day(pd.to_datetime(pd.Series(["2022-01-17T22:00:00Z"]), utc=True))) == [
        pd.Timestamp("2022-01-18")]


def test_day_snapshot_sorted_by_alert_stations_with_share():
    s = gov_day(DF, "2022-01-18", NAMES)
    assert list(s.name) == ["Hebron", "Jenin", "Jericho"]
    assert s.share.iloc[0] == 120 / 140 and s.share.iloc[2] == 0
    assert gov_day(DF, "2022-02-01", NAMES).empty


def test_day_title_names_the_top_governorate():
    t = gov_day_title(gov_day(DF, "2022-01-18", NAMES), "2022-01-18")
    assert t == ("18 Jan 2022: Hebron had the most stations with alert hours, 120 (86% of its 140 active); "
                 "2 of 3 governorates were hit")
    quiet = gov_day(DF, "2022-01-18", NAMES).assign(alert_stations_hll=0)
    assert "no station had a frost, heat or wet hour" in gov_day_title(quiet, "2022-01-18")


def test_daily_totals_add_disjoint_governorates():
    t = gov_daily_totals(DF)
    assert list(t.day) == [pd.Timestamp("2022-01-17"), pd.Timestamp("2022-01-18")]
    assert list(t.alert_stations) == [180, 132] and list(t.active_stations) == [230, 260]


def test_top10_merges_exact_counts_and_ranks():
    row = {"top10_cms": [{"station_id": "S2", "event_type": "frost_hour", "est_count": 5},
                         {"station_id": "S1", "event_type": "frost_hour", "est_count": 9},
                         {"station_id": "S3", "event_type": "wet_hour", "est_count": 5}],
           "top10_exact": [{"station_id": "S1", "event_type": "frost_hour", "count": 8}]}
    t = top10_table(row)
    assert list(t.station_id) == ["S1", "S2", "S3"] and list(t["rank"]) == [1, 2, 3]
    assert t.exact_hours.iloc[0] == 8 and t.exact_hours.iloc[1:].isna().all()
    assert top10_title(t, "Hebron", "2022-01-18") == "Hebron, 18 Jan: S1 leads with ~9 frost hours (Count-Min estimate)"


def test_top10_empty_or_missing():
    assert top10_table({"top10_cms": []}).empty
    assert top10_table({}).empty
    assert top10_table({"top10_cms": [{"station_id": "S1", "event_type": "heat_hour", "est_count": 3}]}
                       ).exact_hours.isna().all()


def test_day_options_cover_hours_and_default_to_a_full_replay_day():
    partial = windows([("PS0101", "2022-01-18T22:00:00Z", 90, 1, 180)])     # 2 h of 19 Jan
    df = pd.concat([partial, DF], ignore_index=True)
    opts, default = gov_day_options(df, "replay")
    assert list(opts.day) == [pd.Timestamp(d) for d in ("2022-01-19", "2022-01-18", "2022-01-17")]
    assert list(opts.hours) == [2, 24, 24]
    assert default == 1
    assert gov_day_options(df, "live")[1] == 0
