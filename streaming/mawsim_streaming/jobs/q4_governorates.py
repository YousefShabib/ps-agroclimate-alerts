"""Q4 - governorate aggregation per local day.
 * HLL part (streaming aggregation): active_stations_hll, alert_stations_hll, n_readings  (approx_count_distinct)
 * CMS part (foreachBatch): top-10 stations by alert-hours via a Count-Min Sketch (Beesan's mawsim_pds)
Both write to MongoDB `governorate_windows` with a field-merging update (never replace).
Exact distinct counting is not supported in streaming - that is the point of HLL (see EXPLAIN.md).

Run:  python -m mawsim_streaming.jobs.q4_governorates --stream replay --rsd 0.02
"""
import argparse
import os
import pickle
import signal
from collections import defaultdict
from datetime import datetime, timedelta

from pyspark.sql import functions as F

from .. import metrics
from ..config import checkpoint_root, contracts, default_checkpoint, default_watermark, mongo_db, mongo_uri
from ..io import iso, read_kafka, write_mongo
from ..logic.governorates import ExactTopK, alert_events, cms_key, parse_cms_key
from ..logic.state import iso_z, local_day, local_day_start_utc
from ..spark import build_spark


def hll_windows(clean, th, wm, rsd):
    g = th["governorate_alert_hours"]
    is_alert = ((F.col("t2m_corr") < g["frost_hour"]["t2m_corr_below"])
                | (F.col("t2m_corr") > g["heat_hour"]["t2m_corr_above"])
                | (F.col("precip") >= g["wet_hour"]["precip_at_least_mm"]))
    return (clean.withWatermark("ts", wm)
            .groupBy(F.window("ts", "1 day", "1 day", th["local_day"]["spark_window_start"]), "gov_code")
            .agg(F.approx_count_distinct("station_id", rsd).alias("active_stations_hll"),
                 F.approx_count_distinct(F.when(is_alert, F.col("station_id")), rsd).alias("alert_stations_hll"),
                 F.count(F.lit(1)).alias("n_readings")))


def make_hll_sink(stream, rsd, qname):
    def sink(df, batch_id):
        df.persist()
        if df.count() == 0:
            df.unpersist()
            return
        out = (df.withColumn("stream", F.lit(stream))
                 .withColumn("window_start", F.col("window.start")).withColumn("window_end", F.col("window.end"))
                 .drop("window").withColumn("rsd", F.lit(float(rsd)))
                 .withColumn("_id", F.concat_ws("|", F.col("stream"), F.col("gov_code"), iso(F.col("window_start")))))
        write_mongo(out, "governorate_windows", operation="update")
        print(f"[{qname}] batch={batch_id} governorate-days={out.count()}")
        df.unpersist()
    return sink


def make_topk_factory(kind, th, cms=None):
    """Returns (shared_cms_or_None, new_topk_fn, kind_used). Falls back to an exact counter without mawsim_pds."""
    p = th["pds"]
    if kind == "cms":
        try:
            from mawsim_pds import CountMinSketch, TopK
            cms = cms or CountMinSketch.for_error(p["cms_eps"], p["cms_delta"])
            return cms, (lambda: TopK(p["topk_k"], cms)), "cms"
        except ImportError:
            print("[Q4] mawsim_pds not installed: top-10 falls back to an EXACT counter")
    return None, (lambda: ExactTopK(p["topk_k"])), "exact"


def make_cms_sink(spark, stream, th, kind, pickle_path, save_every, qname):
    from pymongo import MongoClient, UpdateOne
    cms, new_topk, used = make_topk_factory(kind, th)
    topks = {}
    if pickle_path and os.path.exists(pickle_path):
        try:
            with open(pickle_path, "rb") as f:
                saved = pickle.load(f)
            if saved.get("kind") == used:
                cms, topks = saved["cms"], saved["topks"]
                cms, new_topk, used = make_topk_factory(kind, th, cms)
                print(f"[Q4] CMS state loaded from {pickle_path}")
        except Exception as e:
            print(f"[Q4] could not load CMS state ({e}); starting empty")
    coll = MongoClient(mongo_uri())[mongo_db()]["governorate_windows"]
    counter = {"n": 0}
    off = th["local_day"]["utc_offset_hours"]

    def save():
        if pickle_path:
            os.makedirs(os.path.dirname(pickle_path) or ".", exist_ok=True)
            with open(pickle_path, "wb") as f:
                pickle.dump({"cms": cms, "topks": topks, "kind": used}, f)

    def sink(df, batch_id):
        rows = (df.select("gov_code", "station_id", iso(F.col("ts")).alias("ts_s"), "t2m_corr", "precip")
                  .collect())
        groups = defaultdict(list)
        for r in rows:
            ts = datetime.strptime(r["ts_s"], "%Y-%m-%dT%H:%M:%SZ")
            day = local_day(ts, off)
            for ev in alert_events(r["t2m_corr"], r["precip"], th):
                groups[(r["gov_code"], day)].append(cms_key(r["gov_code"], r["station_id"], day.isoformat(), ev))
        ops = []
        for (gov, day), keys in groups.items():
            tk = topks.get((gov, day))
            if tk is None:
                tk = topks[(gov, day)] = new_topk()
            tk.update(keys)
            top = []
            for k, est in tk.items():
                _, sid, _, ev = parse_cms_key(k)
                top.append({"station_id": sid, "event_type": ev, "est_count": int(est)})
            ws = local_day_start_utc(day, off)
            ops.append(UpdateOne({"_id": f"{stream}|{gov}|{iso_z(ws)}"},
                                 {"$set": {"gov_code": gov, "stream": stream, "window_start": ws,
                                           "window_end": ws + timedelta(days=1), "top10_cms": top}},
                                 upsert=True))
        if ops:
            coll.bulk_write(ops, ordered=False)
        counter["n"] += 1
        if counter["n"] % save_every == 0:
            save()
        print(f"[{qname}] batch={batch_id} alert-hour keys={sum(len(v) for v in groups.values())} "
              f"governorate-days={len(groups)} sketch={used}")
    return sink, save


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Q4: governorate HLL counts and CMS top-10.")
    ap.add_argument("--stream", choices=["replay", "live"], default="replay")
    ap.add_argument("--watermark", default=default_watermark())
    ap.add_argument("--checkpoint-dir", default=None)
    ap.add_argument("--max-offsets", type=int, default=20000)
    ap.add_argument("--rsd", type=float, default=None, help="HLL relative std dev (default 0.02 from thresholds)")
    ap.add_argument("--sketch", choices=["cms", "exact"], default="cms")
    ap.add_argument("--only", choices=["hll", "cms", "both"], default="both")
    ap.add_argument("--starting-offsets", default=None)
    ap.add_argument("--trigger-seconds", type=int, default=5)
    ap.add_argument("--save-every", type=int, default=20)
    return ap.parse_args(argv)


def main(argv=None):
    a = parse_args(argv)
    sch, th = contracts()
    stream = a.stream
    rsd = a.rsd if a.rsd is not None else th["governorate_alert_hours"]["hll_rsd_default"]
    topic = sch.TOPIC_CLEAN_REPLAY if stream == "replay" else sch.TOPIC_CLEAN_LIVE
    start = a.starting_offsets or ("earliest" if stream == "replay" else "latest")
    spark = build_spark(f"Q4-governorates-{stream}")
    metrics.install(spark)


    raw = read_kafka(spark, topic, start, a.max_offsets)
    clean = (raw.select(F.from_json(F.col("value").cast("string"), sch.CLEAN_SCHEMA).alias("m")).select("m.*")
             .filter(F.col("event_id").isNotNull()).withColumn("ts", F.to_timestamp("ts")))
    base = a.checkpoint_dir or default_checkpoint("q4", stream)
    save_fn = None
    if a.only in ("hll", "both"):
        qn = f"Q4-hll-{stream}"
        (hll_windows(clean, th, a.watermark, rsd).writeStream.outputMode("update")
         .foreachBatch(make_hll_sink(stream, rsd, qn)).queryName(qn)
         .option("checkpointLocation", f"{base}/hll").trigger(processingTime=f"{a.trigger_seconds} seconds").start())
    if a.only in ("cms", "both"):
        qn = f"Q4-cms-{stream}"
        sink, save_fn = make_cms_sink(spark, stream, th, a.sketch,
                                      os.path.join(checkpoint_root(), f"cms-{stream}.pkl"), a.save_every, qn)
        (clean.writeStream.foreachBatch(sink).queryName(qn).option("checkpointLocation", f"{base}/cms")
         .trigger(processingTime=f"{a.trigger_seconds} seconds").start())


    def stop_all(*_):
        for q in spark.streams.active:
            q.stop()
    signal.signal(signal.SIGTERM, stop_all)
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        stop_all()
    finally:
        if save_fn:
            save_fn()
        spark.stop()


if __name__ == "__main__":
    main()

