"""Q1 logic: elevation (lapse) correction and the clean record. DataFrame -> DataFrame."""
from pyspark.sql import DataFrame, functions as F

from ..io import iso
from .lapse import corrected_temp


def add_lapse_correction(df: DataFrame, lapse: float) -> DataFrame:
    """t2m_corr = t2m + lapse * (elev_m - cell_elev_m); null stays null."""
    return df.withColumn(
        "t2m_corr",
        F.when(F.col("t2m").isNull(), F.lit(None).cast("double"))
         .otherwise(F.col("t2m") + F.lit(lapse) * (F.col("elev_m") - F.col("cell_elev_m"))))


def to_clean(valid: DataFrame, stations: DataFrame, stream: str, lapse: float) -> DataFrame:
    """valid: parsed READING rows (ts still the original ISO string).
    stations: station_id, gov_code, elev_m, cell_elev_m. Returns CLEAN_SCHEMA columns (all ISO strings)."""
    joined = valid.join(F.broadcast(stations), "station_id", "inner")
    joined = add_lapse_correction(joined, lapse)
    return joined.select(
        F.col("schema_version"), "event_id", "station_id", "gov_code", "ts", "interval_h",
        "t2m", "t2m_corr", "rh2m", "ws2m", "precip", "source",
        F.lit(stream).alias("stream"), "ingest_ts",
        iso(F.current_timestamp()).alias("clean_ts"))


CLEAN_COLS = ["schema_version", "event_id", "station_id", "gov_code", "ts", "interval_h",
              "t2m", "t2m_corr", "rh2m", "ws2m", "precip", "source", "stream", "ingest_ts", "clean_ts"]

