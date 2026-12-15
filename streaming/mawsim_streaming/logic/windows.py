"""Q2 window logic (event time, watermark) and alert rules. All functions: DataFrame -> DataFrame.
Thresholds always come from thresholds.yaml (passed in as `th`)."""
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import IntegerType

from ..config import contracts
from ..io import iso


def frost_windows(df: DataFrame, th: dict, wm: str) -> DataFrame:
    """12 h sliding window every 1 h: hours below 0 and below -2 per station."""
    f, s = th["alerts"]["frost"], th["alerts"]["severe_frost"]
    return (df.withWatermark("ts", wm)
            .groupBy(F.window("ts", f["window"], f["slide"]), "station_id", "gov_code")
            .agg(F.sum(F.when(F.col("t2m_corr") < f["temp_below_c"], F.col("interval_h")).otherwise(0.0)).alias("hours_below_0"),
                 F.sum(F.when(F.col("t2m_corr") < s["temp_below_c"], F.col("interval_h")).otherwise(0.0)).alias("hours_below_m2"),
                 F.min("t2m_corr").alias("t2m_min"),
                 F.count(F.lit(1)).alias("n_readings")))



def heat_windows(df: DataFrame, th: dict, wm: str) -> DataFrame:
    """Tumbling local day (UTC+2 -> window starts 22:00 UTC): hours above 35."""
    h = th["alerts"]["heat"]
    return (df.withWatermark("ts", wm)
            .groupBy(F.window("ts", h["window"], h["window"], th["local_day"]["spark_window_start"]),
                     "station_id", "gov_code")
            .agg(F.sum(F.when(F.col("t2m_corr") > h["temp_above_c"], F.col("interval_h")).otherwise(0.0)).alias("hours_above_35"),
                 F.max("t2m_corr").alias("t2m_max"),
                 F.count(F.lit(1)).alias("n_readings")))




def rain_windows(df: DataFrame, th: dict, wm: str) -> DataFrame:
    """24 h sliding window every 1 h: accumulated rain."""
    r = th["alerts"]["heavy_rain"]
    return (df.withWatermark("ts", wm)
            .groupBy(F.window("ts", r["window"], r["slide"]), "station_id", "gov_code")
            .agg(F.sum(F.coalesce(F.col("precip"), F.lit(0.0))).alias("rain_mm"),
                 F.count(F.lit(1)).alias("n_readings")))


WINDOW_FUNCS = {"frost12h": frost_windows, "heat1d": heat_windows, "rain24h": rain_windows}


def flatten_window(df: DataFrame, metric: str, stream: str) -> DataFrame:
    """Adds metric/stream/window_start/window_end/_id/updated_ts to the output of a *_windows function."""
    out = (df.withColumn("metric", F.lit(metric)).withColumn("stream", F.lit(stream))
             .withColumn("window_start", F.col("window.start")).withColumn("window_end", F.col("window.end"))
             .drop("window"))
    return (out.withColumn("_id", F.concat_ws("|", F.col("metric"), F.col("stream"), F.col("station_id"), iso(F.col("window_start"))))
               .withColumn("updated_ts", F.current_timestamp()))




def build_alerts(df: DataFrame, atype: str, severity: str, cond, value_col: str, threshold: float,
                 unit: str, stream: str, source_query: str) -> DataFrame:
    """Rows of `df` (flattened windows) that satisfy `cond` -> ALERT_SCHEMA columns (times as ISO strings)."""
    sch, _ = contracts()
    return (df.filter(cond).select(
        F.lit(sch.SCHEMA_VERSION).cast(IntegerType()).alias("schema_version"),
        F.concat_ws("|", F.lit(atype), F.lit(stream), F.col("station_id"), iso(F.col("window_start"))).alias("alert_id"),
        F.lit(atype).alias("type"),
        F.lit(severity).alias("severity"),
        F.col("station_id"), F.col("gov_code"),
        F.lit(stream).alias("stream"),
        iso(F.col("window_start")).alias("window_start"),
        iso(F.col("window_end")).alias("window_end"),
        F.col(value_col).cast("double").alias("value"),
        F.lit(float(threshold)).alias("threshold"),
        F.lit(unit).alias("unit"),
        F.lit(None).cast(IntegerType()).alias("lead_h"),
        F.lit(source_query).alias("source_query"),
        iso(F.current_timestamp()).alias("created_ts")))


def frost_alerts(win: DataFrame, th: dict, stream: str) -> DataFrame:
    f, s = th["alerts"]["frost"], th["alerts"]["severe_frost"]
    a = build_alerts(win, "frost", "warning", F.col("hours_below_0") >= f["min_hours"],
                     "hours_below_0", f["min_hours"], "h", stream, "Q2")
    b = build_alerts(win, "severe_frost", "severe", F.col("hours_below_m2") >= s["min_hours"],
                     "hours_below_m2", s["min_hours"], "h", stream, "Q2")
    return a.unionByName(b)


def heat_alerts(win: DataFrame, th: dict, stream: str) -> DataFrame:
    h = th["alerts"]["heat"]
    return build_alerts(win, "heat", "warning", F.col("hours_above_35") >= h["min_hours"],
                        "hours_above_35", h["min_hours"], "h", stream, "Q2")


def rain_alerts(win: DataFrame, th: dict, stream: str) -> DataFrame:
    r = th["alerts"]["heavy_rain"]
    return build_alerts(win, "heavy_rain", "warning", F.col("rain_mm") >= r["min_mm"],
                        "rain_mm", r["min_mm"], "mm", stream, "Q2")


ALERT_FUNCS = {"frost12h": frost_alerts, "heat1d": heat_alerts, "rain24h": rain_alerts}

