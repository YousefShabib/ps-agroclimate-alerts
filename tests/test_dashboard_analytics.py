"""Season vs normal + trends page shaping (T24): no MongoDB, no Streamlit."""
import sys

import pandas as pd
import pytest

from conftest import ROOT

sys.path.insert(0, str(ROOT / "dashboard"))
from data import (  # noqa: E402
    curve_title, doy_to_date, season_snapshot, season_start, season_title, sen_line, trend_series,
    trend_title, trends_title,
)

NAMES = {"PS0101": "Jenin", "PS0102": "Tubas"}


def curves(rows):
    return pd.DataFrame(rows, columns=["gov_code", "day_of_season", "cum_rain_mm", "p20", "median", "p80"])


def test_season_days_start_on_1_september():
    assert season_start("2021-22") == pd.Timestamp("2021-09-01")
    assert doy_to_date("2021-22", 1) == pd.Timestamp("2021-09-01")
    assert doy_to_date("2021-22", 123) == pd.Timestamp("2022-01-01")     # 30+31+30+31 = 122 days
    assert list(doy_to_date("2021-22", pd.Series([1, 2]))) == [pd.Timestamp("2021-09-01"),
                                                              pd.Timestamp("2021-09-02")]


def test_snapshot_takes_last_day_up_to_doy_and_flags_dry():
    c = curves([
        ("PS0101", 100, 50.0, 80.0, 120.0, 200.0),
        ("PS0101", 101, 60.0, 82.0, 121.0, 205.0),
        ("PS0101", 102, 99.0, 90.0, 130.0, 210.0),   # after the snapshot day: ignored
        ("PS0102", 99, 150.0, 70.0, 100.0, 140.0),   # Tubas has no row on day 101: uses day 99
    ])
    s = season_snapshot(c, 101).set_index("gov_code")
    assert s.loc["PS0101", "cum_rain_mm"] == 60.0 and bool(s.loc["PS0101", "below_p20"])
    assert s.loc["PS0101", "pct_of_median"] == pytest.approx(100 * 60 / 121)
    assert s.loc["PS0102", "day_of_season"] == 99 and not s.loc["PS0102", "below_p20"]
    assert list(season_snapshot(c, 101).gov_code) == ["PS0101", "PS0102"]   # driest first


def test_zero_median_gives_no_percentage():
    s = season_snapshot(curves([("PS0101", 3, 0.0, 0.0, 0.0, 0.0)]), 3)
    assert s.pct_of_median.isna().all() and not s.below_p20.any()
    assert "not enough rain yet" in season_title(s, NAMES, "2021-22", 3)
    assert "the normal is still 0 mm" in curve_title(curves([("PS0101", 3, 1.0, 0.0, 0.0, 0.0)]), "Jenin",
                                                      "2021-22", 3)


def test_titles_state_the_finding():
    c = curves([("PS0101", 150, 60.0, 80.0, 120.0, 200.0), ("PS0102", 150, 130.0, 70.0, 100.0, 140.0)])
    t = season_title(season_snapshot(c, 150), NAMES, "2021-22", 150)
    assert t.startswith("2021-22, by 28 Jan: 1 of 2 governorates are below the dry 20th percentile")
    assert "driest is Jenin at 50% of normal" in t
    assert curve_title(c[c.gov_code == "PS0102"], "Tubas", "2021-22", 150).endswith(
        "130% of the median, inside the normal range")


def test_sen_line_goes_through_the_series():
    s = trend_series([{"season": "2003-04", "value": 30.0}, {"season": "2001-02", "value": 10.0},
                      {"season": "2002-03", "value": 20.0}])
    assert list(s.year) == [2001, 2002, 2003]                       # sorted by season
    assert list(sen_line(s, 100.0)) == pytest.approx([10.0, 20.0, 30.0])   # 10 per year = 100 per decade
    assert sen_line(trend_series([]), 1.0).empty


def test_trend_titles():
    t = pd.DataFrame({"scope_id": ["PS0101", "PS0102"], "sen_slope_per_decade": [-12.5, 3.0],
                      "mk_p": [0.01, 0.4], "n_seasons": [24, 24]})
    t["significant"] = t.mk_p < 0.05
    assert trends_title(t, NAMES, "frost_hours") == (
        "Frost hours: significant trend in 1 of 2 governorates (1 falling); strongest Jenin -12.5 h per decade")
    assert trend_title(t.iloc[1], "Tubas", "frost_hours").endswith("over 24 seasons, not significant (p = 0.40)")
    none = t.assign(significant=False)
    assert "no governorate has a significant trend" in trends_title(none, NAMES, "heat_hours")
