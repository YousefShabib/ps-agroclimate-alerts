"""Shared sinks: alerts go to MongoDB (upsert on alert_id) and to the Kafka `alerts` topic."""
from pyspark.sql import DataFrame, functions as F

from .config import contracts
from .io import write_mongo, write_kafka

ALERT_COLS = ["schema_version", "alert_id", "type", "severity", "station_id", "gov_code", "stream",
              "window_start", "window_end", "value", "threshold", "unit", "lead_h", "source_query", "created_ts"]



def alerts_for_mongo(alerts: DataFrame) -> DataFrame:
    """ISO strings -> BSON dates, plus the deterministic _id."""
    out = alerts.withColumn("_id", F.col("alert_id"))
    for c in ("window_start", "window_end", "created_ts"):
        out = out.withColumn(c, F.to_timestamp(F.col(c)))
    return out




def write_alerts(alerts: DataFrame) -> int:
    """alerts: ALERT_SCHEMA columns with ISO-string times. Returns the number of rows written."""
    alerts = alerts.select(*ALERT_COLS).dropDuplicates(["alert_id"])
    n = alerts.count()
    if n == 0:
        return 0
    topic = contracts()[0].TOPIC_ALERTS
    write_mongo(alerts_for_mongo(alerts), "alerts")
    write_kafka(alerts, topic, ALERT_COLS, key="station_id")
    return n


