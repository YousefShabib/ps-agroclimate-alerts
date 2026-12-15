"""Q5 - forecast alerts: newest forecast per station, elevation-corrected, same rules as Q2 over the next 48 h.
stream = "forecast"; alert types forecast_frost / forecast_severe_frost / forecast_heat / forecast_heavy_rain.

Run:  python -m mawsim_streaming.jobs.q5_forecast
"""
import argparse
import signal
from datetime import datetime

from pyspark.sql import functions as F

from .. import metrics
from ..config import contracts, default_checkpoint, default_stations_csv
from ..io import read_kafka
from ..logic.clean import add_lapse_correction
from ..logic.forecast import forecast_alerts
from ..sinks import ALERT_COLS, write_alerts
from ..spark import build_spark

FMT = "%Y-%m-%dT%H:%M:%SZ"


def make_sink(spark, stations, th, lapse, qname):
    sch, _ = contracts()

    def sink(batch_df, batch_id):
        parsed = (batch_df.select(F.from_json(F.col("value").cast("string"), sch.FORECAST_SCHEMA).alias("m"))
                  .select("m.*").filter(F.col("event_id").isNotNull()))
        joined = add_lapse_correction(parsed.join(F.broadcast(stations), "station_id"), lapse)
        rows = [{"station_id": r["station_id"], "gov_code": r["gov_code"],
                 "issued_ts": datetime.strptime(r["issued_ts"], FMT), "ts": datetime.strptime(r["ts"], FMT),
                 "t2m_corr": r["t2m_corr"], "precip": r["precip"]}
                for r in joined.select("station_id", "gov_code", "issued_ts", "ts", "t2m_corr", "precip").collect()]
        if not rows:
            return
        alerts = forecast_alerts(rows, th, datetime.utcnow())
        if not alerts:
            print(f"[{qname}] batch={batch_id} forecast rows={len(rows)} alerts=0")
            return
        df = spark.createDataFrame([tuple(a[c] for c in ALERT_COLS) for a in alerts], schema=sch.ALERT_SCHEMA)
        n = write_alerts(df)
        print(f"[{qname}] batch={batch_id} forecast rows={len(rows)} alerts={n}")
    return sink


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Q5: forecast alerts.")
    ap.add_argument("--stations-csv", default=default_stations_csv())
    ap.add_argument("--checkpoint-dir", default=None)
    ap.add_argument("--max-offsets", type=int, default=100000,
                    help="large on purpose: all 48 forecast hours of a station should arrive in one batch")
    ap.add_argument("--starting-offsets", default="latest")
    ap.add_argument("--trigger-seconds", type=int, default=10)
    return ap.parse_args(argv)



def main(argv=None):
    a = parse_args(argv)
    sch, th = contracts()
    qname = "Q5-forecast"
    spark = build_spark("Q5-forecast")
    metrics.install(spark)
    stations = (spark.read.csv(a.stations_csv, header=True, schema=sch.STATION_SCHEMA)
                .select("station_id", "gov_code", "elev_m", "cell_elev_m").cache())
    raw = read_kafka(spark, sch.TOPIC_FORECAST, a.starting_offsets, a.max_offsets)
    ckpt = a.checkpoint_dir or default_checkpoint("q5", "forecast")
    q = (raw.writeStream.foreachBatch(make_sink(spark, stations, th, th["lapse_rate_c_per_m"], qname))
         .queryName(qname).option("checkpointLocation", ckpt)
         .trigger(processingTime=f"{a.trigger_seconds} seconds").start())
    signal.signal(signal.SIGTERM, lambda *_: q.stop())
    try:
        q.awaitTermination()
    except KeyboardInterrupt:
        q.stop()
    finally:
        spark.stop()



if __name__ == "__main__":
    main()


