"""Q1 - clean: Kafka -> parse -> drop malformed -> dedup (Bloom) -> stream-static join -> lapse correction
-> MongoDB `readings_hourly` + Kafka `weather.clean.<stream>`.

Run:  python -m mawsim_streaming.jobs.q1_clean --stream replay
"""
import argparse
import os
import signal
import time
import uuid

from pyspark.sql import functions as F

from .. import metrics
from ..config import (contracts, default_checkpoint, default_stations_csv, default_watermark,
                      checkpoint_root)
from ..dedup import make_dedup
from ..io import read_kafka, write_kafka, write_mongo
from ..logic.clean import CLEAN_COLS, to_clean
from ..spark import build_spark


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Q1: clean, dedupe, join stations, elevation-correct.")
    ap.add_argument("--stream", choices=["replay", "live"], default="replay")
    ap.add_argument("--watermark", default=default_watermark(), help="accepted for CLI uniformity (Q1 has no window)")
    ap.add_argument("--checkpoint-dir", default=None)
    ap.add_argument("--max-offsets", type=int, default=20000)
    ap.add_argument("--stations-csv", default=default_stations_csv())
    ap.add_argument("--dedup", choices=["bloom", "exact"], default="bloom")
    ap.add_argument("--bloom-n", type=int, default=4_000_000)
    ap.add_argument("--bloom-p", type=float, default=0.01)
    ap.add_argument("--starting-offsets", default=None, help="default: earliest (replay) / latest (live)")
    ap.add_argument("--trigger-seconds", type=int, default=5)
    ap.add_argument("--save-every", type=int, default=20, help="save the dedup filter every N batches")
    return ap.parse_args(argv)


def main(argv=None):
    a = parse_args(argv)
    sch, th = contracts()
    stream = a.stream
    in_topic = sch.TOPIC_HOURLY if stream == "replay" else sch.TOPIC_NOW
    out_topic = sch.TOPIC_CLEAN_REPLAY if stream == "replay" else sch.TOPIC_CLEAN_LIVE
    ckpt = a.checkpoint_dir or default_checkpoint("q1", stream)
    start = a.starting_offsets or ("earliest" if stream == "replay" else "latest")
    lapse = th["lapse_rate_c_per_m"]
    run_id = uuid.uuid4().hex[:8]
    component = f"Q1-{stream}"

    spark = build_spark(f"Q1-clean-{stream}")
    metrics.install(spark)
    stations = (spark.read.csv(a.stations_csv, header=True, schema=sch.STATION_SCHEMA)
                .select("station_id", "gov_code", "elev_m", "cell_elev_m").cache())
    print(f"[Q1] stations: {stations.count()} from {a.stations_csv}")

    dedup_path = os.path.join(checkpoint_root(), f"bloom-{stream}.bin")
    dedup, kind = make_dedup(a.dedup, a.bloom_n, a.bloom_p, dedup_path)
    print(f"[Q1] dedup = {kind} ({dedup_path})")

    raw = read_kafka(spark, in_topic, start, a.max_offsets)
    parsed = raw.select(F.from_json(F.col("value").cast("string"), sch.READING_SCHEMA).alias("m")).select("m.*")

    state = {"saved": 0, "busy": False}

    def sink(batch_df, batch_id):
        t0 = time.time()
        batch_df.persist()
        n_in = batch_df.count()
        if n_in == 0:
            batch_df.unpersist()
            return
            state["busy"] = True
        malformed = batch_df.filter(F.col("event_id").isNull() | F.col("station_id").isNull()
                                    | F.to_timestamp("ts").isNull()).count()
        valid = (batch_df.filter(F.col("event_id").isNotNull() & F.col("station_id").isNotNull()
                                 & F.to_timestamp("ts").isNotNull())
                 .dropDuplicates(["event_id"]))
        ids = [r[0] for r in valid.select("event_id").collect()]
        seen = dedup.check_and_add_many(ids)
        keep = [i for i, s in zip(ids, seen) if not s]
        dup_dropped = n_in - malformed - len(keep)
        out_n = no_station = 0
        if keep:
            keep_df = spark.createDataFrame([(i,) for i in keep], "event_id string")
            clean = to_clean(valid.join(F.broadcast(keep_df), "event_id"), stations, stream, lapse).cache()
            out_n = clean.count()
            no_station = len(keep) - out_n
            mongo_df = (clean.withColumn("_id", F.concat_ws("|", F.col("event_id"), F.col("stream")))
                             .withColumn("ts", F.to_timestamp("ts")))
            write_mongo(mongo_df, "readings_hourly")
            write_kafka(clean, out_topic, CLEAN_COLS, key="station_id")
            clean.unpersist()
        metrics.log_counters(f"{component}-counters", run_id, batch_id, num_input_rows=n_in, malformed=malformed,
                             dup_dropped=dup_dropped, no_station=no_station, out_rows=out_n,
                             batch_seconds=round(time.time() - t0, 3))
        print(f"[Q1-{stream}] batch={batch_id} in={n_in} malformed={malformed} dup_dropped={dup_dropped} "
              f"no_station={no_station} out={out_n}")
        batch_df.unpersist()
        state["saved"] += 1
        if state["saved"] % a.save_every == 0:
            dedup.save(dedup_path)
            state["busy"] = False

    q = (parsed.writeStream.foreachBatch(sink).queryName(component)
         .option("checkpointLocation", ckpt).trigger(processingTime=f"{a.trigger_seconds} seconds").start())
    signal.signal(signal.SIGTERM, lambda *_: q.stop())
    try:
        q.awaitTermination()
    except KeyboardInterrupt:
        q.stop()
    finally:
        if not state["busy"]:
            dedup.save(dedup_path)
            print("[Q1] dedup filter saved")
        else:
            print("[Q1] stopped inside a batch: filter not saved (the batch will be re-run)")
        spark.stop()


if __name__ == "__main__":
    main()

