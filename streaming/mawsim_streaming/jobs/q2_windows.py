"""Q2 - event-time windows with a watermark (the mandatory stateful query).
Three queries per stream, one aggregation each: frost12h (12 h sliding / 1 h), heat1d (local day, tumbling),
rain24h (24 h sliding / 1 h). Output mode `update`; sink = foreachBatch -> MongoDB `window_aggregates`,
alerts -> MongoDB `alerts` + Kafka `alerts`.

Run:  python -m mawsim_streaming.jobs.q2_windows --stream replay --watermark "6 hours"
"""
import argparse
import signal

from pyspark.sql import functions as F

from .. import metrics
from ..config import contracts, default_checkpoint, default_watermark
from ..io import read_kafka, write_mongo
from ..logic.windows import ALERT_FUNCS, WINDOW_FUNCS, flatten_window
from ..sinks import write_alerts
from ..spark import build_spark


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Q2: frost / heat / rain windows and alerts.")
    ap.add_argument("--stream", choices=["replay", "live"], default="replay")
    ap.add_argument("--watermark", default=default_watermark())
    ap.add_argument("--checkpoint-dir", default=None, help="base dir; one sub-dir per metric")
    ap.add_argument("--max-offsets", type=int, default=20000)
    ap.add_argument("--metrics", nargs="+", default=list(WINDOW_FUNCS), choices=list(WINDOW_FUNCS))
    ap.add_argument("--starting-offsets", default=None)
    ap.add_argument("--trigger-seconds", type=int, default=5)
    return ap.parse_args(argv)


def make_sink(spark, metric, stream, th, qname):
    def sink(df, batch_id):
        df.persist()
        if df.count() == 0:
            df.unpersist()
            return
        agg = flatten_window(df, metric, stream)
        write_mongo(agg, "window_aggregates")
        n_alerts = write_alerts(ALERT_FUNCS[metric](agg, th, stream))
        print(f"[{qname}] batch={batch_id} windows={agg.count()} alerts={n_alerts}")
        if batch_id % 10 == 0:
            for q in spark.streams.active:
                if q.name == qname and q.lastProgress:
                    print(f"[{qname}] stateOperators: {q.lastProgress.get('stateOperators')}")
        df.unpersist()
    return sink



def main(argv=None):
    a = parse_args(argv)
    sch, th = contracts()
    stream = a.stream
    topic = sch.TOPIC_CLEAN_REPLAY if stream == "replay" else sch.TOPIC_CLEAN_LIVE
    start = a.starting_offsets or ("earliest" if stream == "replay" else "latest")
    spark = build_spark(f"Q2-windows-{stream}")
    metrics.install(spark)

    raw = read_kafka(spark, topic, start, a.max_offsets)
    clean = (raw.select(F.from_json(F.col("value").cast("string"), sch.CLEAN_SCHEMA).alias("m")).select("m.*")
             .filter(F.col("event_id").isNotNull())
             .withColumn("ts", F.to_timestamp("ts")))

    for metric in a.metrics:
        qname = f"Q2-{metric}-{stream}"
        ckpt = (f"{a.checkpoint_dir}/{metric}" if a.checkpoint_dir
                else default_checkpoint(f"q2-{metric}", stream))
        windows = WINDOW_FUNCS[metric](clean, th, a.watermark)
        (windows.writeStream.outputMode("update").foreachBatch(make_sink(spark, metric, stream, th, qname))
         .queryName(qname).option("checkpointLocation", ckpt)
         .trigger(processingTime=f"{a.trigger_seconds} seconds").start())
        print(f"[Q2] started {qname} (watermark {a.watermark}, checkpoint {ckpt})")

    def stop_all(*_):
        for q in spark.streams.active:
            q.stop()
    signal.signal(signal.SIGTERM, stop_all)
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        stop_all()
    finally:
        spark.stop()



if __name__ == "__main__":
    main()

