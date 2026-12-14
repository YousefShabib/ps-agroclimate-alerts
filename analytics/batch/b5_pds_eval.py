import argparse
import csv
import json
import os
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F
from mawsim_pds import (
    BloomFilter,
    CountMinSketch,
    TopK,
    hll_memory_bytes,
    hll_precision_for_rsd,
)
from batch.spark_utils import (
    get_repo_paths,
    get_spark,
    load_station_schema_and_thresholds,
    upsert_to_mongo,
)


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def eval_bloom(event_ids: list[str], scale: int, p_values: list[float]) -> list[dict]:
    """Compare BloomFilter vs exact Python set across false-positive rates p."""
    n_items = len(event_ids)
    # Simulate 20% duplicate traffic + 10,000 unseen probe keys to measure empirical FPR
    dup_sample = event_ids[: max(1, n_items // 5)]
    probe_unseen = [f"UNSEEN_PROBE|{i}" for i in range(10_000)]

    t0 = time.perf_counter()
    exact_set = set(event_ids)
    for k in dup_sample:
        _ = k in exact_set
    time_ms_exact = round((time.perf_counter() - t0) * 1000.0, 2)
    mem_bytes_exact = sys.getsizeof(exact_set) + sum(sys.getsizeof(k) for k in list(exact_set)[:2000]) * max(1, len(exact_set) // 2000)

    results = []
    for p in p_values:
        bf = BloomFilter.for_capacity(n=max(100, len(exact_set)), p=p, seed=42)
        t1 = time.perf_counter()
        bf.check_and_add_many(event_ids)
        bf.check_and_add_many(dup_sample)
        time_ms_approx = round((time.perf_counter() - t1) * 1000.0, 2)

        fp = sum(1 for k in probe_unseen if k in bf)
        fpr_obs = round(fp / len(probe_unseen), 6)
        param_tag = f"p={p}"
        results.append({
            "_id": f"bloom|dedup_scale|{scale}|{param_tag}|run1",
            "structure": "bloom",
            "experiment": "dedup_scale",
            "scale": scale,
            "params": {"n": len(exact_set), "p": p},
            "n_items": n_items,
            "approx_value": float(len(exact_set) + fp),
            "exact_value": float(len(exact_set)),
            "abs_error": float(fp),
            "rel_error": round(fp / max(1, len(exact_set)), 6),
            "fpr_observed": fpr_obs,
            "mem_bytes_approx": int(bf.memory_bytes()),
            "mem_bytes_exact": int(mem_bytes_exact),
            "time_ms_approx": time_ms_approx,
            "time_ms_exact": time_ms_exact,
            "run_ts": _now_iso(),
        })
    return results


def eval_cms_topk(alert_keys: list[str], scale: int, eps_values: list[float], delta: float, k: int) -> list[dict]:
    """Compare CountMinSketch + TopK vs exact Counter on alert-hour keys."""
    n_items = len(alert_keys)
    t0 = time.perf_counter()
    exact_counts = Counter(alert_keys)
    exact_top = exact_counts.most_common(k)
    time_ms_exact = round((time.perf_counter() - t0) * 1000.0, 2)
    mem_bytes_exact = sys.getsizeof(exact_counts) + sum(sys.getsizeof(key) + 28 for key in exact_counts)

    exact_top1_val = float(exact_top[0][1]) if exact_top else 0.0
    exact_top_keys = {key for key, _ in exact_top}

    results = []
    for eps in eps_values:
        cms = CountMinSketch.for_error(eps=eps, delta=delta, seed=42)
        topk = TopK(k=k, cms=cms)
        t1 = time.perf_counter()
        topk.update(alert_keys)
        approx_top = topk.items()
        time_ms_approx = round((time.perf_counter() - t1) * 1000.0, 2)

        # Mean relative error across exact top-k heavy hitters
        if exact_top:
            abs_errs = [abs(cms.estimate(key) - cnt) for key, cnt in exact_top]
            rel_errs = [abs(cms.estimate(key) - cnt) / max(1, cnt) for key, cnt in exact_top]
            mean_abs_err = round(sum(abs_errs) / len(abs_errs), 4)
            mean_rel_err = round(sum(rel_errs) / len(rel_errs), 6)
        else:
            mean_abs_err = 0.0
            mean_rel_err = 0.0

        approx_top1_val = float(approx_top[0][1]) if approx_top else 0.0
        param_tag = f"eps={eps}_delta={delta}"
        results.append({
            "_id": f"cms|alert_topk|{scale}|{param_tag}|run1",
            "structure": "cms",
            "experiment": "alert_topk",
            "scale": scale,
            "params": {"eps": eps, "delta": delta, "k": k},
            "n_items": n_items,
            "approx_value": approx_top1_val,
            "exact_value": exact_top1_val,
            "abs_error": mean_abs_err,
            "rel_error": mean_rel_err,
            "fpr_observed": None,
            "mem_bytes_approx": int(cms.memory_bytes()),
            "mem_bytes_exact": int(mem_bytes_exact),
            "time_ms_approx": time_ms_approx,
            "time_ms_exact": time_ms_exact,
            "run_ts": _now_iso(),
        })
    return results


def eval_hll(spark, df_scaled, scale: int, rsd_values: list[float]) -> list[dict]:
    """Compare Spark HLL++ approx_count_distinct vs exact countDistinct per governorate."""
    n_items = df_scaled.count()
    t0 = time.perf_counter()
    exact_rows = (
        df_scaled.groupBy("gov_code")
        .agg(F.countDistinct("station_id").alias("exact_cnt"))
        .collect()
    )
    time_ms_exact = round((time.perf_counter() - t0) * 1000.0, 2)
    exact_map = {r["gov_code"]: int(r["exact_cnt"]) for r in exact_rows}
    # Exact distinct tracking across 16 governorates requires storing all distinct station_ids per gov
    mem_bytes_exact = sum(cnt * 64 for cnt in exact_map.values()) + 1024

    results = []
    for rsd in rsd_values:
        t1 = time.perf_counter()
        approx_rows = (
            df_scaled.groupBy("gov_code")
            .agg(F.approx_count_distinct("station_id", rsd=rsd).alias("approx_cnt"))
            .collect()
        )
        time_ms_approx = round((time.perf_counter() - t1) * 1000.0, 2)

        abs_errs = []
        rel_errs = []
        tot_approx = 0
        tot_exact = 0
        for r in approx_rows:
            gov = r["gov_code"]
            apx = int(r["approx_cnt"])
            ext = exact_map.get(gov, 0)
            tot_approx += apx
            tot_exact += ext
            abs_errs.append(abs(apx - ext))
            rel_errs.append(abs(apx - ext) / max(1, ext))

        mean_abs_err = round(sum(abs_errs) / max(1, len(abs_errs)), 4)
        mean_rel_err = round(sum(rel_errs) / max(1, len(rel_errs)), 6)
        param_tag = f"rsd={rsd}"
        results.append({
            "_id": f"hll|gov_distinct|{scale}|{param_tag}|run1",
            "structure": "hll",
            "experiment": "gov_distinct",
            "scale": scale,
            "params": {"rsd": rsd, "precision_p": hll_precision_for_rsd(rsd)},
            "n_items": n_items,
            "approx_value": float(tot_approx),
            "exact_value": float(tot_exact),
            "abs_error": mean_abs_err,
            "rel_error": mean_rel_err,
            "fpr_observed": None,
            "mem_bytes_approx": int(hll_memory_bytes(rsd) * max(1, len(exact_map))),
            "mem_bytes_exact": int(mem_bytes_exact),
            "time_ms_approx": time_ms_approx,
            "time_ms_exact": time_ms_exact,
            "run_ts": _now_iso(),
        })
    return results


def backfill_governorate_windows_exact(df_hourly, thresholds: dict, skip_mongo: bool = False) -> int:
    """Fill exact baselines into existing MongoDB `governorate_windows` docs using `UpdateOne` merge."""
    if skip_mongo:
        return 0
    try:
        from pymongo import MongoClient, UpdateOne
    except ImportError:
        return 0

    mongo_uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    mongo_db = os.getenv("MONGO_DB", "mawsim")
    try:
        client = MongoClient(mongo_uri, serverSelectionTimeoutMS=2000)
        client.admin.command("ping")
    except Exception:
        return 0

    col = client[mongo_db]["governorate_windows"]
    if col.count_documents({}) == 0:
        client.close()
        return 0

    frost_below = float(thresholds["governorate_alert_hours"]["frost_hour"]["t2m_corr_below"])
    heat_above = float(thresholds["governorate_alert_hours"]["heat_hour"]["t2m_corr_above"])
    wet_min_mm = float(thresholds["governorate_alert_hours"]["wet_hour"]["precip_at_least_mm"])

    # Compute exact per (gov_code, local_date)
    df_tagged = df_hourly.withColumn(
        "event_type",
        F.when(F.col("t2m_corr") < frost_below, F.lit("frost_hour"))
        .when(F.col("t2m_corr") > heat_above, F.lit("heat_hour"))
        .when(F.col("precip") >= wet_min_mm, F.lit("wet_hour"))
        .otherwise(F.lit(None)),
    )

    active_rows = (
        df_tagged.groupBy("gov_code", "local_date")
        .agg(
            F.countDistinct("station_id").alias("active_stations_exact"),
            F.countDistinct(F.when(F.col("event_type").isNotNull(), F.col("station_id"))).alias("alert_stations_exact"),
        )
        .collect()
    )
    active_map = {(r["gov_code"], str(r["local_date"])): (int(r["active_stations_exact"]), int(r["alert_stations_exact"])) for r in active_rows}

    event_rows = (
        df_tagged.filter(F.col("event_type").isNotNull())
        .groupBy("gov_code", "local_date", "station_id", "event_type")
        .agg(F.count("*").alias("cnt"))
        .collect()
    )
    top_map: dict[tuple[str, str], list[dict]] = {}
    for r in event_rows:
        key = (r["gov_code"], str(r["local_date"]))
        top_map.setdefault(key, []).append({
            "station_id": r["station_id"],
            "event_type": r["event_type"],
            "count": int(r["cnt"]),
        })
    for key in top_map:
        top_map[key] = sorted(top_map[key], key=lambda x: -x["count"])[:10]

    ops = []
    for doc in col.find({}, {"_id": 1, "gov_code": 1, "window_start": 1}):
        ws = doc.get("window_start")
        day_str = ws.strftime("%Y-%m-%d") if hasattr(ws, "strftime") else str(ws)[:10]
        key = (doc.get("gov_code"), day_str)
        if key in active_map:
            act_ex, alr_ex = active_map[key]
            ops.append(
                UpdateOne(
                    {"_id": doc["_id"]},
                    {"$set": {
                        "active_stations_exact": act_ex,
                        "alert_stations_exact": alr_ex,
                        "top10_exact": top_map.get(key, []),
                    }},
                )
            )

    updated = 0
    if ops:
        res = col.bulk_write(ops, ordered=False)
        updated = res.modified_count
        print(f"[Mongo] Merged exact baselines into {updated:,} governorate_windows docs.")
    client.close()
    return updated


def run_b5(b1_path: str | None = None, output_dir: str | None = None, skip_mongo: bool = False) -> None:
    paths = get_repo_paths()
    _, _, thresholds = load_station_schema_and_thresholds()

    if b1_path is None:
        derived_dir = paths["main_repo"] / "data" / "derived" / "station_hourly"
        b1_path = str(derived_dir if derived_dir.exists() else paths["data_out"] / "b1_station_hourly")
    if output_dir is None:
        output_dir = str(paths["data_out"])

    frost_below = float(thresholds["governorate_alert_hours"]["frost_hour"]["t2m_corr_below"])
    heat_above = float(thresholds["governorate_alert_hours"]["heat_hour"]["t2m_corr_above"])
    wet_min_mm = float(thresholds["governorate_alert_hours"]["wet_hour"]["precip_at_least_mm"])
    rsd_list = [float(x) for x in thresholds["governorate_alert_hours"]["hll_rsd_experiment"]]
    eps_default = float(thresholds["pds"]["cms_eps"])
    delta_default = float(thresholds["pds"]["cms_delta"])
    topk_k = int(thresholds["pds"]["topk_k"])

    spark = get_spark("Mawsim-B5-PDSEval")
    print(f"[B5] Reading station_hourly from: {b1_path}")
    df_hourly = spark.read.parquet(b1_path).cache()

    all_metrics: list[dict] = []
    # Scale experiments: 1%, 10%, 100% of dataset (matching CONTRACTS.md scale in {1, 10, 100})
    for scale in [1, 10, 100]:
        df_scaled = df_hourly if scale == 100 else df_hourly.sample(withReplacement=False, fraction=scale / 100.0, seed=42)
        df_scaled = df_scaled.cache()

        # 1. HLL++ experiment via Spark SQL
        all_metrics.extend(eval_hll(spark, df_scaled, scale=scale, rsd_values=rsd_list))

        # Collect event_ids and alert-hour keys (capped at 500k rows for fast local Python PDS timing)
        sample_rows = (
            df_scaled.select(
                F.concat_ws("|", F.col("station_id"), F.date_format("ts", "yyyy-MM-dd'T'HH:mm:ss'Z'")).alias("event_id"),
                "station_id",
                F.col("local_date").cast("string").alias("local_day"),
                F.when(F.col("t2m_corr") < frost_below, F.lit("frost_hour"))
                .when(F.col("t2m_corr") > heat_above, F.lit("heat_hour"))
                .when(F.col("precip") >= wet_min_mm, F.lit("wet_hour"))
                .otherwise(F.lit(None))
                .alias("event_type"),
            )
            .limit(500_000)
            .collect()
        )

        event_ids = [r["event_id"] for r in sample_rows]
        alert_keys = [
            f"{r['station_id']}|{r['local_day']}|{r['event_type']}"
            for r in sample_rows
            if r["event_type"] is not None
        ]

        # 2. Bloom filter experiment
        all_metrics.extend(eval_bloom(event_ids, scale=scale, p_values=[0.001, 0.01, 0.05]))

        # 3. Count-Min Sketch + Top-K experiment
        all_metrics.extend(
            eval_cms_topk(alert_keys, scale=scale, eps_values=[0.0005, eps_default, 0.005], delta=delta_default, k=topk_k)
        )
        df_scaled.unpersist()

    # Save CSV and JSONL for notebook B6 / report
    out_path = Path(output_dir)
    jsonl_file = out_path / "b5_pds_metrics.jsonl"
    csv_file = out_path / "b5_pds_metrics.csv"

    with open(jsonl_file, "w", encoding="utf-8") as f:
        for m in all_metrics:
            f.write(json.dumps(m) + "\n")

    fieldnames = [
        "_id", "structure", "experiment", "scale", "n_items",
        "approx_value", "exact_value", "abs_error", "rel_error", "fpr_observed",
        "mem_bytes_approx", "mem_bytes_exact", "time_ms_approx", "time_ms_exact", "run_ts",
    ]
    with open(csv_file, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(all_metrics)

    print(f"[B5] Generated {len(all_metrics)} PDS evaluation metrics -> {csv_file}")
    for m in all_metrics:
        if m["scale"] == 100:
            print(
                f"  {m['_id']}: approx={m['approx_value']}, exact={m['exact_value']}, "
                f"rel_err={m['rel_error']}, mem_approx={m['mem_bytes_approx']}B vs exact={m['mem_bytes_exact']}B"
            )

    upsert_to_mongo("pds_metrics", all_metrics, skip_mongo=skip_mongo)
    backfill_governorate_windows_exact(df_hourly, thresholds, skip_mongo=skip_mongo)

    df_hourly.unpersist()
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="B5: Evaluate Bloom, CMS/TopK, and HLL++ against exact Spark/Python baselines.")
    parser.add_argument("--b1-path", default=None, help="Input B1 station_hourly parquet path")
    parser.add_argument("--output-dir", default=None, help="Output directory")
    parser.add_argument("--skip-mongo", action="store_true", help="Skip MongoDB upserts")
    args = parser.parse_args()
    run_b5(args.b1_path, args.output_dir, args.skip_mongo)