"""Q3 - per-station arbitrary state with applyInPandasWithState: consecutive dry days and the sowing window.

State design (one tuple per station, see logic/state.py): season, cur_day, cur_day_rain, dry_streak,
dry_start, last10 (JSON), sowing_open_date, season_rain. A local day (UTC+2) closes when a reading of a
later local day arrives. Output rows carry kind = "state" | "alert".

Run:  python -m mawsim_streaming.jobs.q3_state --stream replay
"""
import argparse
import signal


from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupStateTimeout

from .. import metrics
from ..config import contracts, default_checkpoint, default_watermark
from ..io import read_kafka, write_mongo
from ..logic.state import (STATE_SCHEMA, StateConfig, new_state, process_rows, state_from_tuple,
                           state_to_tuple)
from ..sinks import write_alerts
from ..spark import build_spark

OUT_SCHEMA = ("kind string, station_id string, gov_code string, season string, dry_streak_days int, "
              "last_day string, rain_10d_mm double, sowing_open_date string, season_rain_mm double, "
              "a_type string, a_severity string, a_window_start string, a_window_end string, "
              "a_value double, a_threshold double, a_unit string")
OUT_COLS = [c.split()[0] for c in OUT_SCHEMA.split(", ")]


def make_func(cfg: StateConfig):
    """Returns the function given to applyInPandasWithState (runs on the Python workers)."""
    def func(key, pdf_iter, state):
        import pandas as pd
        station_id = key[0]
        st = state_from_tuple(state.get) if state.exists else new_state()
        rows, gov = [], None
        for pdf in pdf_iter:
            for ts, pr, g in zip(pdf["ts"], pdf["precip"], pdf["gov_code"]):
                t = pd.Timestamp(ts)
                if t.tzinfo is not None:
                    t = t.tz_convert("UTC").tz_localize(None)
                rows.append((t.to_pydatetime(), None if pd.isna(pr) else float(pr)))
                gov = g
        alerts, _late = process_rows(st, rows, cfg)
        state.update(state_to_tuple(st))
        out = [["state", station_id, gov, st["season"], int(st["dry_streak"]), st["cur_day"],
                float(sum(x[1] for x in st["last10"])), st["sowing_open_date"], float(st["season_rain"]),
                None, None, None, None, None, None, None]]
        for al in alerts:
            out.append(["alert", station_id, gov, st["season"], None, None, None, None, None,
                        al["type"], al["severity"], al["window_start"], al["window_end"],
                        float(al["value"]), float(al["threshold"]), al["unit"]])
        res = pd.DataFrame(out, columns=OUT_COLS)
        for c in ("dry_streak_days", "rain_10d_mm", "season_rain_mm", "a_value", "a_threshold"):
            res[c] = pd.to_numeric(res[c])
        yield res
    return func



def make_sink(spark, stream, qname):
    sch, _ = contracts()

    def sink(df, batch_id):
        df.persist()
        if df.count() == 0:
            df.unpersist()
            return
        st = (df.filter("kind = 'state'")
              .select("station_id", "gov_code", "season", "dry_streak_days",
                      F.to_date("last_day").alias("last_day"), "rain_10d_mm",
                      F.to_date("sowing_open_date").alias("sowing_open_date"), "season_rain_mm")
              .withColumn("stream", F.lit(stream))
              .withColumn("_id", F.concat_ws("|", F.lit(stream), F.col("station_id")))
              .withColumn("updated_ts", F.current_timestamp()))
        write_mongo(st, "station_state")
        al = df.filter("kind = 'alert'").select(
            F.lit(sch.SCHEMA_VERSION).cast("int").alias("schema_version"),
            F.concat_ws("|", F.col("a_type"), F.lit(stream), F.col("station_id"), F.col("a_window_start")).alias("alert_id"),
            F.col("a_type").alias("type"), F.col("a_severity").alias("severity"),
            "station_id", "gov_code", F.lit(stream).alias("stream"),
            F.col("a_window_start").alias("window_start"), F.col("a_window_end").alias("window_end"),
            F.col("a_value").alias("value"), F.col("a_threshold").alias("threshold"), F.col("a_unit").alias("unit"),
            F.lit(None).cast("int").alias("lead_h"), F.lit("Q3").alias("source_query"),
            F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("created_ts"))
        n_al = write_alerts(al)
        print(f"[{qname}] batch={batch_id} stations={st.count()} alerts={n_al}")
        df.unpersist()
    return sink


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Q3: dry spells and sowing window (stateful).")
    ap.add_argument("--stream", choices=["replay", "live"], default="replay")
    ap.add_argument("--watermark", default=default_watermark())
    ap.add_argument("--checkpoint-dir", default=None)
    ap.add_argument("--max-offsets", type=int, default=20000)
    ap.add_argument("--starting-offsets", default=None)
    ap.add_argument("--trigger-seconds", type=int, default=5)
    return ap.parse_args(argv)


def main(argv=None):
    a = parse_args(argv)
    sch, th = contracts()
    stream = a.stream
    topic = sch.TOPIC_CLEAN_REPLAY if stream == "replay" else sch.TOPIC_CLEAN_LIVE
    start = a.starting_offsets or ("earliest" if stream == "replay" else "latest")
    qname = f"Q3-{stream}"
    spark = build_spark(f"Q3-state-{stream}")
    metrics.install(spark)
    cfg = StateConfig.from_thresholds(th)

    raw = read_kafka(spark, topic, start, a.max_offsets)
    clean = (raw.select(F.from_json(F.col("value").cast("string"), sch.CLEAN_SCHEMA).alias("m")).select("m.*")
             .filter(F.col("event_id").isNotNull())
             .withColumn("ts", F.to_timestamp("ts"))
             .select("station_id", "gov_code", "ts", "precip")
             .withWatermark("ts", a.watermark))
    out = clean.groupBy("station_id").applyInPandasWithState(
        make_func(cfg), OUT_SCHEMA, STATE_SCHEMA, "update", GroupStateTimeout.NoTimeout)

    ckpt = a.checkpoint_dir or default_checkpoint("q3", stream)
    q = (out.writeStream.outputMode("update").foreachBatch(make_sink(spark, stream, qname))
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

    