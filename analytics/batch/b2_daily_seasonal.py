import argparse
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from batch.spark_utils import (
    get_repo_paths,
    get_spark,
    load_station_schema_and_thresholds,
)


def compute_seasonal_metrics(df_daily, wet_months: list[int], dry_day_below_mm: float, sowing_rain_mm: float, sowing_within_days: int):
    """Compute the 5 contract seasonal metrics per (station_id, gov_code, season)."""
    # Day of season: Sep 1 of season_start_year = day 1
    season_start_date = F.to_date(F.concat(F.substring("season", 1, 4), F.lit("-09-01")))
    df = df_daily.withColumn("day_of_season", F.datediff(F.col("local_date"), season_start_date) + F.lit(1))

    # 1. Sowing window open DOY: first day where rolling `sowing_within_days` rain >= `sowing_rain_mm`
    w_sowing = (
        Window.partitionBy("station_id", "season")
        .orderBy("day_of_season")
        .rowsBetween(-(sowing_within_days - 1), 0)
    )
    df = df.withColumn("rain_10d_mm", F.sum("daily_rain_mm").over(w_sowing))
    df_sowing = (
        df.filter(F.col("rain_10d_mm") >= sowing_rain_mm)
        .groupBy("station_id", "season")
        .agg(F.min("day_of_season").alias("sowing_open_doy"))
    )

    # 2. Longest dry spell in wet_months: consecutive days with daily_rain_mm < dry_day_below_mm
    df_wet = df.filter(F.col("local_month").isin(wet_months)).withColumn(
        "is_dry", F.when(F.col("daily_rain_mm") < dry_day_below_mm, F.lit(1)).otherwise(F.lit(0))
    )
    w_seq = Window.partitionBy("station_id", "season").orderBy("local_date")
    # Islands-and-gaps: group consecutive dry days via cumulative count of non-dry days
    df_wet = df_wet.withColumn(
        "dry_group",
        F.sum(F.when(F.col("is_dry") == 0, F.lit(1)).otherwise(F.lit(0))).over(w_seq),
    )
    df_streaks = (
        df_wet.filter(F.col("is_dry") == 1)
        .groupBy("station_id", "season", "dry_group")
        .agg(F.count("*").alias("streak_len"))
        .groupBy("station_id", "season")
        .agg(F.max("streak_len").alias("longest_dry_spell"))
    )

    # 3. Totals per station-season
    df_totals = (
        df.groupBy("station_id", "gov_code", "gov_name_en", "region", "season")
        .agg(
            F.sum("frost_hours").cast("double").alias("frost_hours"),
            F.sum("heat_hours").cast("double").alias("heat_hours"),
            F.round(F.sum("daily_rain_mm"), 2).alias("season_rain_mm"),
        )
    )

    df_station_season = (
        df_totals
        .join(df_sowing, on=["station_id", "season"], how="left")
        .join(df_streaks, on=["station_id", "season"], how="left")
        .withColumn("longest_dry_spell", F.coalesce(F.col("longest_dry_spell"), F.lit(0)).cast("double"))
        .withColumn("sowing_open_doy", F.col("sowing_open_doy").cast("double"))
    )

    # Governorate-level seasonal metrics (mean across stations in governorate)
    df_gov_season = (
        df_station_season
        .groupBy("gov_code", "gov_name_en", "region", "season")
        .agg(
            F.round(F.avg("frost_hours"), 2).alias("frost_hours"),
            F.round(F.avg("heat_hours"), 2).alias("heat_hours"),
            F.round(F.avg("season_rain_mm"), 2).alias("season_rain_mm"),
            F.round(F.avg("sowing_open_doy"), 2).alias("sowing_open_doy"),
            F.round(F.avg("longest_dry_spell"), 2).alias("longest_dry_spell"),
        )
    )

    return df, df_station_season, df_gov_season


def run_b2(b1_path: str | None = None, output_dir: str | None = None) -> None:
    paths = get_repo_paths()
    _, _, thresholds = load_station_schema_and_thresholds()

    if b1_path is None:
        derived_dir = paths["main_repo"] / "data" / "derived" / "station_hourly"
        b1_path = str(derived_dir if derived_dir.exists() else paths["data_out"] / "b1_station_hourly")
    if output_dir is None:
        output_dir = str(paths["data_out"])

    frost_below = float(thresholds["governorate_alert_hours"]["frost_hour"]["t2m_corr_below"])
    heat_above = float(thresholds["governorate_alert_hours"]["heat_hour"]["t2m_corr_above"])
    wet_min_mm = float(thresholds["governorate_alert_hours"]["wet_hour"]["precip_at_least_mm"])
    wet_months = [int(m) for m in thresholds["season"]["wet_months"]]
    dry_day_below_mm = float(thresholds["alerts"]["dry_spell"]["dry_day_below_mm"])
    sowing_rain_mm = float(thresholds["alerts"]["sowing_window_open"]["rain_mm"])
    sowing_within_days = int(thresholds["alerts"]["sowing_window_open"]["within_days"])

    spark = get_spark("Mawsim-B2-DailySeasonal")
    print(f"[B2] Reading station_hourly from: {b1_path}")
    df_hourly = spark.read.parquet(b1_path)

    # Daily aggregation per station
    df_daily = (
        df_hourly.groupBy(
            "station_id", "gov_code", "gov_name_en", "region", "season", "local_date", "local_month"
        )
        .agg(
            F.sum(F.when(F.col("t2m_corr") < frost_below, 1).otherwise(0)).alias("frost_hours"),
            F.sum(F.when(F.col("t2m_corr") > heat_above, 1).otherwise(0)).alias("heat_hours"),
            F.sum(F.when(F.col("precip") >= wet_min_mm, 1).otherwise(0)).alias("wet_hours"),
            F.round(F.sum(F.coalesce(F.col("precip"), F.lit(0.0))), 3).alias("daily_rain_mm"),
            F.round(F.min("t2m_corr"), 2).alias("t2m_min"),
            F.round(F.max("t2m_corr"), 2).alias("t2m_max"),
            F.round(F.avg("t2m_corr"), 2).alias("t2m_mean"),
            F.count("*").alias("n_hours"),
        )
    )

    df_daily_doy, df_station_season, df_gov_season = compute_seasonal_metrics(
        df_daily, wet_months, dry_day_below_mm, sowing_rain_mm, sowing_within_days
    )

    daily_out = f"{output_dir}/b2_daily"
    st_season_out = f"{output_dir}/b2_station_season"
    gov_season_out = f"{output_dir}/b2_gov_season"

    df_daily_doy.write.mode("overwrite").partitionBy("season").parquet(daily_out)
    df_station_season.write.mode("overwrite").parquet(st_season_out)
    df_gov_season.write.mode("overwrite").parquet(gov_season_out)

    print(f"[B2] Daily rows: {df_daily_doy.count():,}")
    print(f"[B2] Station-season rows: {df_station_season.count():,}")
    print(f"[B2] Governorate-season rows: {df_gov_season.count():,}")
    df_gov_season.orderBy("gov_code", "season").show(10, truncate=False)
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="B2: Daily & seasonal agro-climate metrics per station and governorate.")
    parser.add_argument("--b1-path", default=None, help="Input B1 station_hourly parquet path")
    parser.add_argument("--output-dir", default=None, help="Output directory for B2 parquet tables")
    args = parser.parse_args()
    run_b2(args.b1_path, args.output_dir)