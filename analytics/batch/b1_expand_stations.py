import argparse
from pyspark.sql import functions as F
from batch.spark_utils import (
    get_repo_paths,
    get_spark,
    load_station_schema_and_thresholds,
)


def run_b1(b0_path: str | None = None, output_path: str | None = None) -> None:
    paths = get_repo_paths()
    station_schema, _, thresholds = load_station_schema_and_thresholds()

    if b0_path is None:
        b0_path = str(paths["data_out"] / "b0_power_clean")
    if output_path is None:
        output_path = str(paths["data_out"] / "b1_station_hourly")

    lapse_rate = float(thresholds["lapse_rate_c_per_m"])
    utc_offset_h = int(thresholds["local_day"]["utc_offset_hours"])
    season_start_month = int(thresholds["season"]["start_month"])

    spark = get_spark("Mawsim-B1-ExpandStations")

    print(f"[B1] Loading stations from: {paths['stations_csv']}")
    df_stations = (
        spark.read
        .option("header", True)
        .schema(station_schema)
        .csv(str(paths["stations_csv"]))
    )
    station_count = df_stations.count()
    print(f"[B1] Loaded {station_count} stations across {df_stations.select('cell_id').distinct().count()} POWER cells.")

    df_power = spark.read.parquet(b0_path).drop("cell_lat", "cell_lon", "cell_elev_m", "year")

    # Broadcast join small 969-row station lookup onto POWER cell readings
    df_joined = df_power.join(F.broadcast(df_stations), on="cell_id", how="inner")

    # Lapse-rate elevation temperature correction: t2m_corr = t2m + lapse_rate * (elev_m - cell_elev_m)
    df_expanded = df_joined.withColumn(
        "t2m_corr",
        F.round(
            F.col("t2m") + F.lit(lapse_rate) * (F.col("elev_m") - F.col("cell_elev_m")),
            3,
        ),
    )

    # Local timestamp (fixed UTC+2 per contracts/thresholds.yaml) & agricultural season ("YYYY-YY")
    local_ts = F.expr(f"ts + INTERVAL {utc_offset_h} HOURS")
    local_year = F.year(local_ts)
    local_month = F.month(local_ts)
    season_start_year = F.when(local_month >= season_start_month, local_year).otherwise(local_year - 1)

    df_final = (
        df_expanded
        .withColumn("local_ts", local_ts)
        .withColumn("local_date", F.to_date(local_ts))
        .withColumn("local_month", local_month)
        .withColumn(
            "season",
            F.concat(
                season_start_year.cast("string"),
                F.lit("-"),
                F.lpad((season_start_year + 1) % 100, 2, "0"),
            ),
        )
        .select(
            "station_id",
            "gov_code",
            "gov_name_en",
            "region",
            "cell_id",
            "elev_m",
            "cell_elev_m",
            "ts",
            "local_ts",
            "local_date",
            "local_month",
            "season",
            "t2m",
            "t2m_corr",
            "rh2m",
            "ws2m",
            "precip",
        )
    )

    expanded_count = df_final.count()
    print(f"[B1] Expanded station-hourly rows: {expanded_count:,}")

    (
        df_final.write
        .mode("overwrite")
        .partitionBy("season")
        .parquet(output_path)
    )
    print(f"[B1] Saved expanded station data to: {output_path}")
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="B1: Expand POWER cells to 969 stations with lapse-rate correction.")
    parser.add_argument("--b0-path", default=None, help="Input B0 cleaned parquet directory")
    parser.add_argument("--output", default=None, help="Output directory for B1 station-hourly parquet")
    args = parser.parse_args()
    run_b1(args.b0_path, args.output)