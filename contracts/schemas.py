"""Mawsim Stream - shared message and record schemas. CONTRACT FILE.

Owner: Yousef (main repo `contracts/`). Members import it, never edit it in their own repo.
A change needs a DECISIONS.md entry agreed by all three members (see docs/CONTRACTS.md).

All timestamps are ISO-8601 strings in UTC with a trailing "Z", e.g. "2021-12-20T03:00:00Z".
Kafka record key = station_id (UTF-8). Kafka record value = one JSON object (UTF-8), fields below.
"""
from pyspark.sql.types import (
    BooleanType, DoubleType, IntegerType, StringType, StructField, StructType,
)

SCHEMA_VERSION = 1

# ---- Kafka topics -----------------------------------------------------------------
TOPIC_HOURLY = "weather.hourly"              # NASA POWER replay (producer: Yousef)
TOPIC_NOW = "weather.now"                    # Open-Meteo current, every 15 min (producer: Yousef)
TOPIC_FORECAST = "weather.forecast"          # Open-Meteo hourly forecast, next 48 h (producer: Yousef)
TOPIC_IMERG = "rain.imerg"                   # GPM IMERG Early, optional (producer: Yousef)
TOPIC_CLEAN_REPLAY = "weather.clean.replay"  # Q1 output for the replay stream (writer: Ansam)
TOPIC_CLEAN_LIVE = "weather.clean.live"      # Q1 output for the live stream (writer: Ansam)
TOPIC_ALERTS = "alerts"                      # Q2/Q3/Q5 alerts (writer: Ansam)
TOPIC_CONTROL = "control.replay"             # dashboard -> replay producer commands (writer: Yousef)

SOURCES = ("power", "open-meteo-now", "open-meteo-forecast", "imerg-early", "mock")

# ---- reading v1: weather.hourly, weather.now, rain.imerg ----------------------------
# event_id  = f"{station_id}|{ts}"  -> identical for a duplicate of the same reading
# t2m       = 2 m air temperature of the NASA/model grid cell, deg C, NOT elevation corrected
# rh2m      = relative humidity %, ws2m = wind speed m/s at 2 m
# precip    = mm that fell during the interval that ENDS at ts
# interval_h= length of that interval in hours (1.0 for POWER hourly, 0.25 for Open-Meteo current)
# inject    = null | "late" | "duplicate"; set by the producer for experiments ONLY.
#             Processing code must never read it; evaluation code may.
READING_SCHEMA = StructType([
    StructField("schema_version", IntegerType(), False),
    StructField("event_id", StringType(), False),
    StructField("station_id", StringType(), False),
    StructField("ts", StringType(), False),
    StructField("interval_h", DoubleType(), False),
    StructField("t2m", DoubleType(), True),
    StructField("rh2m", DoubleType(), True),
    StructField("ws2m", DoubleType(), True),
    StructField("precip", DoubleType(), True),
    StructField("source", StringType(), False),
    StructField("ingest_ts", StringType(), False),
    StructField("inject", StringType(), True),
])

# ---- forecast v1: weather.forecast ---------------------------------------------------
# event_id = f"{station_id}|{issued_ts}|{ts}" ; ts = valid time ; lead_h = hours from issued_ts to ts
FORECAST_SCHEMA = StructType([
    StructField("schema_version", IntegerType(), False),
    StructField("event_id", StringType(), False),
    StructField("station_id", StringType(), False),
    StructField("issued_ts", StringType(), False),
    StructField("ts", StringType(), False),
    StructField("lead_h", IntegerType(), False),
    StructField("t2m", DoubleType(), True),
    StructField("rh2m", DoubleType(), True),
    StructField("ws2m", DoubleType(), True),
    StructField("precip", DoubleType(), True),
    StructField("source", StringType(), False),
    StructField("ingest_ts", StringType(), False),
])

# ---- clean reading v1: weather.clean.replay / weather.clean.live (written by Q1) -------
# = reading v1 without `inject`, deduplicated, joined with stations, plus:
CLEAN_SCHEMA = StructType([
    StructField("schema_version", IntegerType(), False),
    StructField("event_id", StringType(), False),
    StructField("station_id", StringType(), False),
    StructField("gov_code", StringType(), False),
    StructField("ts", StringType(), False),
    StructField("interval_h", DoubleType(), False),
    StructField("t2m", DoubleType(), True),
    StructField("t2m_corr", DoubleType(), True),
    StructField("rh2m", DoubleType(), True),
    StructField("ws2m", DoubleType(), True),
    StructField("precip", DoubleType(), True),
    StructField("source", StringType(), False),
    StructField("stream", StringType(), False),      # "replay" | "live"
    StructField("ingest_ts", StringType(), False),
    StructField("clean_ts", StringType(), False),
])

# ---- alert v1: alerts --------------------------------------------------------------
ALERT_TYPES = (
    "frost", "severe_frost", "heat", "heavy_rain", "dry_spell", "sowing_window_open",
    "forecast_frost", "forecast_severe_frost", "forecast_heat", "forecast_heavy_rain",
)
# alert_id = f"{type}|{stream}|{station_id}|{window_start}"  (deterministic -> idempotent upserts)
ALERT_SCHEMA = StructType([
    StructField("schema_version", IntegerType(), False),
    StructField("alert_id", StringType(), False),
    StructField("type", StringType(), False),
    StructField("severity", StringType(), False),    # "info" | "warning" | "severe"
    StructField("station_id", StringType(), False),
    StructField("gov_code", StringType(), False),
    StructField("stream", StringType(), False),      # "replay" | "live" | "forecast"
    StructField("window_start", StringType(), False),
    StructField("window_end", StringType(), False),
    StructField("value", DoubleType(), False),       # e.g. hours below 0, mm of rain, dry days
    StructField("threshold", DoubleType(), False),
    StructField("unit", StringType(), False),        # "h" | "mm" | "days" | "degC"
    StructField("lead_h", IntegerType(), True),      # forecast alerts only
    StructField("source_query", StringType(), False),  # "Q2" | "Q3" | "Q5"
    StructField("created_ts", StringType(), False),
])

# ---- control v1: control.replay -------------------------------------------------------
# {"command": "set_rate"|"pause"|"resume"|"jump", "rate": int|null, "to_ts": str|null, "issued_ts": str}
CONTROL_SCHEMA = StructType([
    StructField("command", StringType(), False),
    StructField("rate", IntegerType(), True),
    StructField("to_ts", StringType(), True),
    StructField("issued_ts", StringType(), False),
])

# ---- stations file (data/stations/stations.csv, Mongo `stations`) ----------------------
STATION_SCHEMA = StructType([
    StructField("station_id", StringType(), False),   # "S0001" .. zero-padded 4 digits
    StructField("lat", DoubleType(), False),
    StructField("lon", DoubleType(), False),
    StructField("elev_m", DoubleType(), False),       # SRTM elevation of the station point
    StructField("cell_id", StringType(), False),      # NASA POWER cell, e.g. "c_31.75_35.000"
    StructField("cell_lat", DoubleType(), False),
    StructField("cell_lon", DoubleType(), False),
    StructField("cell_elev_m", DoubleType(), False),  # elevation POWER reports for the cell
    StructField("gov_code", StringType(), False),     # OCHA COD-AB admin-2 pcode, e.g. "PS0101" (Jenin)
    StructField("gov_name_en", StringType(), False),
    StructField("gov_name_ar", StringType(), False),
    StructField("region", StringType(), False),       # "WB" | "GZ"
])

# ---- POWER cell-level hourly Parquet (data/power/hourly/year=YYYY/*.parquet) ----------
POWER_HOURLY_COLUMNS = ["cell_id", "cell_lat", "cell_lon", "cell_elev_m", "ts",
                        "t2m", "rh2m", "ws2m", "precip"]  # ts = Parquet timestamp (UTC)
