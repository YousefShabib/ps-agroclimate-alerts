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


# ------------------------------------------------------------------ PDS page
from data import fmt_bytes, pds_accuracy, pds_title  # noqa: E402


def pds_rows():
    rows = []
    for p, fpr in ((0.001, 0.0006), (0.01, 0.0092), (0.05, 0.0600)):
        rows.append(dict(structure="bloom", scale=100, params={"n": 500000, "p": p}, n_items=500000,
                         fpr_observed=fpr, abs_error=0.0, rel_error=0.0,
                         mem_bytes_approx=599067 if p == 0.01 else 1, mem_bytes_exact=54277432))
    for eps, err in ((0.0005, 3.1), (0.001, 6.7)):
        rows.append(dict(structure="cms", scale=100, params={"eps": eps, "delta": 0.01, "k": 10}, n_items=35356,
                         fpr_observed=None, abs_error=err, rel_error=1.0, mem_bytes_approx=108760,
                         mem_bytes_exact=3381461))
    rows.append(dict(structure="hll", scale=100, params={"rsd": 0.02, "precision_p": 12}, n_items=220164552,
                     fpr_observed=None, abs_error=0.4, rel_error=0.0057, mem_bytes_approx=49152,
                     mem_bytes_exact=63040 / 4))
    return pd.DataFrame(rows)


def test_pds_guarantees():
    df = pds_rows()
    b = pds_accuracy(df, "bloom", 100)
    assert list(b.param) == [0.001, 0.01, 0.05] and list(b.guarantee) == [0.001, 0.01, 0.05]
    assert list(b.within) == [True, True, False]          # 6.0 % > 5 % + 10 % tolerance
    noisy = pds_rows().assign(fpr_observed=lambda d: d.fpr_observed.where(d.fpr_observed < 0.06, 0.0505))
    assert pds_accuracy(noisy, "bloom", 100).within.all()     # 5.05 % on a 5 % target is sampling noise
    c = pds_accuracy(df, "cms", 100)
    assert c.guarantee.tolist() == pytest.approx([0.0005 * 35356, 0.001 * 35356])   # eps * N
    assert c.within.all()
    assert pds_accuracy(df, "hll", 10).empty


def test_pds_titles_and_bytes():
    df = pds_rows()
    assert pds_title(pds_accuracy(df, "bloom", 100), "bloom") == (
        "Bloom filter: measured error 1 of 3 above the guarantee; at p = 0.01 it uses 91× less memory than exact")
    assert pds_title(pds_accuracy(df, "cms", 100), "cms").endswith("at eps = 0.001 it uses 31× less memory than exact")
    assert "3.1× more memory than exact" in pds_title(pds_accuracy(df, "hll", 100), "hll")
    assert fmt_bytes(512) == "512 B" and fmt_bytes(599067) == "585.0 KB" and fmt_bytes(54277432) == "51.8 MB"
