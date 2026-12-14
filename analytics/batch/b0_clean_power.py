import argparse
from pyspark.sql import functions as F
from batch.spark_utils import (
    get_repo_paths,
    get_spark,
    load_station_schema_and_thresholds,
)


def run_b0(input_path: str | None = None, output_path: str | None = None) -> None:
    paths = get_repo_paths()
    _, power_cols, _ = load_station_schema_and_thresholds()

    if input_path is None:
        if paths["full_power_dir"].exists() and any(paths["full_power_dir"].rglob("*.parquet")):
            input_path = str(paths["full_power_dir"])
        else:
            input_path = str(paths["sample_power_file"])

    if output_path is None:
        output_path = str(paths["data_out"] / "b0_power_clean")

    print(f"[B0] Reading raw POWER parquet from: {input_path}")
    spark = get_spark("Mawsim-B0-CleanPower")

    df_raw = spark.read.parquet(input_path)
    raw_count = df_raw.count()

    # Ensure standard column selection & types
    df = df_raw.select(
        F.col("cell_id").cast("string"),
        F.col("cell_lat").cast("double"),
        F.col("cell_lon").cast("double"),
        F.col("cell_elev_m").cast("double"),
        F.col("ts").cast("timestamp"),
        F.col("t2m").cast("double"),
        F.col("rh2m").cast("double"),
        F.col("ws2m").cast("double"),
        F.col("precip").cast("double"),
    )

    # Filter null keys and replace NASA POWER missing sentinels (<= -900) with NULL
    df_clean = (
        df.filter(F.col("cell_id").isNotNull() & F.col("ts").isNotNull())
        .withColumn("t2m", F.when((F.col("t2m") <= -900.0) | (F.col("t2m") < -50.0) | (F.col("t2m") > 65.0), None).otherwise(F.col("t2m")))
        .withColumn("rh2m", F.when((F.col("rh2m") <= -900.0) | (F.col("rh2m") < 0.0) | (F.col("rh2m") > 100.0), None).otherwise(F.col("rh2m")))
        .withColumn("ws2m", F.when((F.col("ws2m") <= -900.0) | (F.col("ws2m") < 0.0) | (F.col("ws2m") > 100.0), None).otherwise(F.col("ws2m")))
        .withColumn("precip", F.when((F.col("precip") <= -900.0) | (F.col("precip") < 0.0), None).otherwise(F.col("precip")))
        .dropDuplicates(["cell_id", "ts"])
        .withColumn("year", F.year("ts"))
    )

    clean_count = df_clean.count()
    print(f"[B0] Raw rows: {raw_count:,} -> Clean deduplicated rows: {clean_count:,}")

    (
        df_clean.write
        .mode("overwrite")
        .partitionBy("year")
        .parquet(output_path)
    )
    print(f"[B0] Saved clean POWER data to: {output_path}")
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="B0: Clean NASA POWER cell-level hourly Parquet.")
    parser.add_argument("--input", default=None, help="Input POWER parquet file or directory")
    parser.add_argument("--output", default=None, help="Output directory for cleaned parquet")
    args = parser.parse_args()
    run_b0(args.input, args.output)