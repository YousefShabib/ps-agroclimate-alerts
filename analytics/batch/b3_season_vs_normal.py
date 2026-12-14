import argparse
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from batch.spark_utils import (
    get_repo_paths,
    get_spark,
    load_station_schema_and_thresholds,
    upsert_to_mongo,
)


def build_cum_rain_and_normals(df_cum, baseline_start: str, baseline_end: str):
    """Compute p20, median (p50), p80 across baseline seasons per (scope, scope_id, day_of_season)."""
    df_base = df_cum.filter(
        (F.col("season") >= baseline_start) & (F.col("season") <= baseline_end)
    )
    # Fallback if sample dataset only contains seasons outside baseline range
    if df_base.rdd.isEmpty():
        df_base = df_cum

    df_normals = (
        df_base.groupBy("scope", "scope_id", "day_of_season")
        .agg(
            F.round(F.percentile_approx("cum_rain_mm", 0.20), 2).alias("p20"),
            F.round(F.percentile_approx("cum_rain_mm", 0.50), 2).alias("median"),
            F.round(F.percentile_approx("cum_rain_mm", 0.80), 2).alias("p80"),
        )
    )

    df_joined = (
        df_cum.join(df_normals, on=["scope", "scope_id", "day_of_season"], how="left")
        .withColumn("below_p20", F.col("cum_rain_mm") < F.col("p20"))
        .withColumn(
            "_id",
            F.concat_ws("|", F.col("scope"), F.col("scope_id"), F.col("season"), F.col("day_of_season").cast("string")),
        )
        .select("_id", "scope", "scope_id", "season", "day_of_season", "cum_rain_mm", "p20", "median", "p80", "below_p20")
    )
    return df_joined


def run_b3(b2_daily_path: str | None = None, output_dir: str | None = None, skip_mongo: bool = False) -> None:
    paths = get_repo_paths()
    _, _, thresholds = load_station_schema_and_thresholds()

    if b2_daily_path is None:
        b2_daily_path = str(paths["data_out"] / "b2_daily")
    if output_dir is None:
        output_dir = str(paths["data_out"])

    baseline_start, baseline_end = thresholds["normals"]["baseline_seasons"]

    spark = get_spark("Mawsim-B3-SeasonVsNormal")
    print(f"[B3] Reading B2 daily from: {b2_daily_path}")
    df_daily = spark.read.parquet(b2_daily_path)

    # 1. Station cumulative rainfall by day_of_season
    w_st = Window.partitionBy("station_id", "season").orderBy("day_of_season").rowsBetween(Window.unboundedPreceding, 0)
    df_st_cum = (
        df_daily
        .withColumn("cum_rain_mm", F.round(F.sum("daily_rain_mm").over(w_st), 2))
        .select(
            F.lit("station").alias("scope"),
            F.col("station_id").alias("scope_id"),
            "season",
            "day_of_season",
            "cum_rain_mm",
        )
    )

    # 2. Governorate daily mean rainfall -> cumulative rainfall by day_of_season
    df_gov_daily = (
        df_daily.groupBy("gov_code", "season", "day_of_season")
        .agg(F.avg("daily_rain_mm").alias("gov_daily_rain_mm"))
    )
    w_gov = Window.partitionBy("gov_code", "season").orderBy("day_of_season").rowsBetween(Window.unboundedPreceding, 0)
    df_gov_cum = (
        df_gov_daily
        .withColumn("cum_rain_mm", F.round(F.sum("gov_daily_rain_mm").over(w_gov), 2))
        .select(
            F.lit("gov").alias("scope"),
            F.col("gov_code").alias("scope_id"),
            "season",
            "day_of_season",
            "cum_rain_mm",
        )
    )

    df_all_cum = df_gov_cum.unionByName(df_st_cum)
    df_result = build_cum_rain_and_normals(df_all_cum, baseline_start, baseline_end)

    out_path = f"{output_dir}/b3_season_vs_normal"
    df_result.write.mode("overwrite").partitionBy("scope", "season").parquet(out_path)

    total_rows = df_result.count()
    print(f"[B3] Computed {total_rows:,} season_vs_normal rows -> {out_path}")
    df_result.filter(F.col("scope") == "gov").orderBy("scope_id", "season", "day_of_season").show(8, truncate=False)

    # Upsert governorate curves (and latest season station curves) to MongoDB
    mongo_df = df_result.filter(F.col("scope") == "gov")
    docs = [row.asDict(recursive=True) for row in mongo_df.collect()]
    upsert_to_mongo("season_vs_normal", docs, skip_mongo=skip_mongo)

    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="B3: Climatology percentiles and season-vs-normal cumulative rainfall.")
    parser.add_argument("--b2-daily-path", default=None, help="Input B2 daily parquet directory")
    parser.add_argument("--output-dir", default=None, help="Output directory")
    parser.add_argument("--skip-mongo", action="store_true", help="Skip MongoDB upsert")
    args = parser.parse_args()
    run_b3(args.b2_daily_path, args.output_dir, args.skip_mongo)