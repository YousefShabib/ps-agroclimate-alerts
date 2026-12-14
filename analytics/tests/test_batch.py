import datetime as dt
import pytest
from pyspark.sql import Row

from batch.spark_utils import get_spark, load_station_schema_and_thresholds
from batch.b2_daily_seasonal import compute_seasonal_metrics
from batch.b3_season_vs_normal import build_cum_rain_and_normals
from batch.b4_trends import mann_kendall_theil_sen, TREND_METRICS
from batch.b5_pds_eval import eval_bloom, eval_cms_topk, eval_hll


@pytest.fixture(scope="module")
def spark():
    s = get_spark("Mawsim-BatchTests")
    yield s
    s.stop()


def test_lapse_rate_formula_matches_contract():
    _, _, thresholds = load_station_schema_and_thresholds()
    lapse = float(thresholds["lapse_rate_c_per_m"])
    assert lapse == pytest.approx(-0.0065)

    # Station at 900 m inside a 300 m grid cell (+600 m higher -> -3.9 C cooler)
    t2m = 20.0
    t2m_corr = t2m + lapse * (900.0 - 300.0)
    assert t2m_corr == pytest.approx(16.1)


def test_b2_sowing_window_and_dry_spell(spark):
    # Build 15 synthetic wet-season days (Nov 1 - Nov 15, 2021) for 1 station:
    # Days 1..3: 10 mm each -> 30 mm within 10 days -> sowing_open_doy = day 3 (Nov 3 = day 64 of season)
    # Days 4..15: 0.0 mm (12 consecutive dry days in wet month 11) -> longest_dry_spell = 12
    rows = []
    start = dt.date(2021, 11, 1)
    for i in range(15):
        d = start + dt.timedelta(days=i)
        rain = 10.0 if i < 3 else 0.0
        rows.append(
            Row(
                station_id="S0001",
                gov_code="PS0101",
                gov_name_en="Jenin",
                region="WB",
                season="2021-22",
                local_date=d,
                local_month=11,
                frost_hours=1 if i == 0 else 0,
                heat_hours=0,
                wet_hours=2 if rain > 0 else 0,
                daily_rain_mm=rain,
                t2m_min=-0.5 if i == 0 else 10.0,
                t2m_max=18.0,
                t2m_mean=12.0,
                n_hours=24,
            )
        )

    df_daily = spark.createDataFrame(rows)
    _, df_st, df_gov = compute_seasonal_metrics(
        df_daily,
        wet_months=[10, 11, 12, 1, 2, 3, 4],
        dry_day_below_mm=1.0,
        sowing_rain_mm=25.0,
        sowing_within_days=10,
    )

    st_res = df_st.collect()[0]
    assert st_res["frost_hours"] == 1.0
    assert st_res["season_rain_mm"] == pytest.approx(30.0)
    # Nov 3 is day 64 since Sep 1 (30 days in Sep + 31 days in Oct + 3 days in Nov)
    assert st_res["sowing_open_doy"] == pytest.approx(64.0)
    assert st_res["longest_dry_spell"] == pytest.approx(12.0)

    gov_res = df_gov.collect()[0]
    assert gov_res["gov_code"] == "PS0101"
    assert gov_res["longest_dry_spell"] == pytest.approx(12.0)


def test_b3_season_vs_normal_percentiles(spark):
    rows = [
        Row(scope="gov", scope_id="PS0101", season="2010-11", day_of_season=100, cum_rain_mm=100.0),
        Row(scope="gov", scope_id="PS0101", season="2011-12", day_of_season=100, cum_rain_mm=200.0),
        Row(scope="gov", scope_id="PS0101", season="2012-13", day_of_season=100, cum_rain_mm=300.0),
        Row(scope="gov", scope_id="PS0101", season="2013-14", day_of_season=100, cum_rain_mm=400.0),
        Row(scope="gov", scope_id="PS0101", season="2014-15", day_of_season=100, cum_rain_mm=500.0),
    ]
    df = spark.createDataFrame(rows)
    out = build_cum_rain_and_normals(df, "2001-02", "2024-25").orderBy("season").collect()

    assert len(out) == 5
    assert out[0]["_id"] == "gov|PS0101|2010-11|100"
    assert out[0]["below_p20"] is True or out[0]["cum_rain_mm"] <= out[0]["p20"]
    assert out[2]["median"] == pytest.approx(300.0)
    assert out[4]["below_p20"] is False


def test_b4_mann_kendall_and_theil_sen():
    # Strictly increasing trend of +10 per season -> +100 per decade, p < 0.05
    series = [(f"{2001 + i:04d}-{(2 + i) % 100:02d}", 100.0 + 10.0 * i) for i in range(10)]
    res = mann_kendall_theil_sen(series)

    assert res["n_seasons"] == 10
    assert res["mk_s"] == 45  # 10 * 9 / 2
    assert res["mk_z"] > 3.5
    assert res["mk_p"] < 0.001
    assert res["sen_slope_per_decade"] == pytest.approx(100.0)
    assert len(res["series"]) == 10
    assert "season_rain_mm" in TREND_METRICS


def test_b5_pds_evaluators(spark):
    event_ids = [f"S0001|2021-12-01T{h:02d}:00:00Z" for h in range(24)] * 10
    bloom_res = eval_bloom(event_ids, scale=1, p_values=[0.01])
    assert len(bloom_res) == 1
    assert bloom_res[0]["_id"] == "bloom|dedup_scale|1|p=0.01|run1"
    assert bloom_res[0]["exact_value"] == 24.0
    assert bloom_res[0]["fpr_observed"] <= 0.05

    alert_keys = ["S0001|2021-12-01|frost_hour"] * 12 + ["S0002|2021-12-01|wet_hour"] * 5
    cms_res = eval_cms_topk(alert_keys, scale=1, eps_values=[0.001], delta=0.01, k=10)
    assert len(cms_res) == 1
    assert cms_res[0]["exact_value"] == 12.0
    assert cms_res[0]["approx_value"] >= 12.0

    df_hll = spark.createDataFrame(
        [Row(gov_code="PS0101", station_id=f"S{i:04d}") for i in range(50)]
    )
    hll_res = eval_hll(spark, df_hll, scale=1, rsd_values=[0.02])
    assert len(hll_res) == 1
    assert hll_res[0]["exact_value"] == 50.0
    assert abs(hll_res[0]["approx_value"] - 50.0) <= 3.0