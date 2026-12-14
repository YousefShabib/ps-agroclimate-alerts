"""Fill a DEVELOPMENT database with contract-shaped documents so the dashboard can be built and
tested before the streaming jobs (Ansam's Q2) write real ones (T16).

It mimics Q2 in pandas on the committed sample: lapse-corrected t2m per station, 12 h windows
sliding by 1 h (frost) and 24 h windows (heavy rain), thresholds from contracts/thresholds.yaml.
Documents follow docs/CONTRACTS.md §4 exactly (same _id formats, BSON dates).

It writes to the database `mawsim_dev` by default, never to `mawsim`, so it cannot mix with real
pipeline output. Run the dashboard against it with MONGO_DB=mawsim_dev.

It also writes 30 minutes of simulated `pipeline_metrics` rows ending now (replay producer + Q1-Q4),
shaped like the producer rows and the Spark progress rows of the contract, for the Pipeline health page.

Run:
    python dashboard/seed_dev_data.py                       # 16-19 Jan 2022, db mawsim_dev
    python dashboard/seed_dev_data.py --metrics-only        # refresh only the simulated metrics
    MONGO_DB=mawsim_dev streamlit run dashboard/app.py
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from pymongo import MongoClient, ReplaceOne

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from producers.common import iso, load_contracts  # noqa: E402
from producers.replay_producer import load_hours  # noqa: E402

SAMPLE = ROOT / "data" / "sample" / "power_hourly_sample.parquet"


def station_hours(start: date, end: date, stations: pd.DataFrame, lapse: float) -> pd.DataFrame:
    cells = load_hours(start, end, SAMPLE)
    df = stations.merge(cells[["cell_id", "ts", "t2m", "precip"]], on="cell_id")
    df["t2m_corr"] = df.t2m + lapse * (df.elev_m - df.cell_elev_m)
    return df.sort_values(["station_id", "ts"])


def windows(df: pd.DataFrame, hours: int, stream: str) -> pd.DataFrame:
    """Trailing `hours`-row windows per station = Spark window(ts, f"{hours} hours", "1 hour")."""
    g = df.groupby("station_id", sort=False)
    w = pd.DataFrame({
        "station_id": df.station_id, "gov_code": df.gov_code,
        "hours_below_0": g.t2m_corr.transform(lambda s: (s < 0).rolling(hours, min_periods=1).sum()),
        "hours_below_m2": g.t2m_corr.transform(lambda s: (s < -2).rolling(hours, min_periods=1).sum()),
        "t2m_min": g.t2m_corr.transform(lambda s: s.rolling(hours, min_periods=1).min()),
        "rain_mm": g.precip.transform(lambda s: s.rolling(hours, min_periods=1).sum()),
        "n_readings": g.ts.transform(lambda s: s.rolling(hours, min_periods=1).count()),
    })
    # the trailing rows ts-(hours-1)h .. ts fall in Spark's window [start, end) with
    # start = ts - (hours-1) h and end = ts + 1 h (start <= ts < end)
    w["window_start"] = df.ts - pd.Timedelta(hours=hours - 1)
    w["window_end"] = df.ts + pd.Timedelta(hours=1)
    w["stream"] = stream
    return w


def to_window_docs(w: pd.DataFrame, metric: str, now: datetime) -> list[dict]:
    out = []
    for r in w.itertuples(index=False):
        ws = r.window_start.to_pydatetime()
        d = {"_id": f"{metric}|{r.stream}|{r.station_id}|{iso(ws)}", "metric": metric,
             "stream": r.stream, "station_id": r.station_id, "gov_code": r.gov_code,
             "window_start": ws, "window_end": r.window_end.to_pydatetime(),
             "n_readings": int(r.n_readings), "updated_ts": now}
        if metric == "frost12h":
            d.update(hours_below_0=float(r.hours_below_0), hours_below_m2=float(r.hours_below_m2),
                     t2m_min=round(float(r.t2m_min), 2))
        else:
            d.update(rain_mm=round(float(r.rain_mm), 2))
        out.append(d)
    return out


def to_alert_docs(w: pd.DataFrame, kind: str, col: str, threshold: float, severity: str,
                  unit: str, version: int, now: datetime) -> list[dict]:
    hit = w[w[col] >= threshold].sort_values("window_start")
    out = []
    for i, r in enumerate(hit.itertuples(index=False)):
        ws = r.window_start.to_pydatetime()
        out.append({"_id": f"{kind}|{r.stream}|{r.station_id}|{iso(ws)}", "schema_version": version,
                    "alert_id": f"{kind}|{r.stream}|{r.station_id}|{iso(ws)}", "type": kind,
                    "severity": severity, "station_id": r.station_id, "gov_code": r.gov_code,
                    "stream": r.stream, "window_start": ws, "window_end": r.window_end.to_pydatetime(),
                    "value": float(getattr(r, col)), "threshold": float(threshold), "unit": unit,
                    "lead_h": None, "source_query": "Q2",
                    # pretend alerts were raised in event-time order, 10 ms apart
                    "created_ts": now + timedelta(milliseconds=10 * i)})
    return out


# Spark query profile for the simulation: (median batch ms, spread, state rows at plateau,
# late rows dropped per batch on average). Q2-Q4 window queries keep state; Q1 dedup keeps ids.
QUERY_PROFILE = {"Q1-replay": (650, 90, 48_000, 0.4), "Q2-replay": (1450, 260, 17_400, 2.5),
                 "Q3-replay": (900, 150, 969, 0.0), "Q4-replay": (1100, 200, 192, 1.0)}


def metrics_docs(now: datetime, minutes: int = 30, rate: int = 1500, seed: int = 7,
                 start_event: datetime = datetime(2021, 11, 1, 1, tzinfo=timezone.utc)) -> list[dict]:
    # 30 min at 1,500 msg/s replays ~116 days: 1 Nov 2021 -> late Feb 2022, inside the sample season
    """Simulated pipeline_metrics rows: replay producer every 10 s, each query every ~5 s."""
    rng = np.random.default_rng(seed)
    run_id = "dev-" + now.strftime("%Y%m%dT%H%M%SZ")
    t0 = now - timedelta(minutes=minutes)
    docs, sent = [], 0
    for b in range(minutes * 6 + 1):
        ts = t0 + timedelta(seconds=10 * b)
        n = int(rng.normal(rate, rate * 0.01)) * 10
        sent += n
        docs.append({"_id": f"replay_producer|{run_id}|{b}", "component": "replay_producer", "run_id": run_id,
                     "batch_id": b, "ts": ts, "num_input_rows": n, "input_rows_per_sec": round(n / 10, 1),
                     "sent": sent, "target_rate": rate, "paused": False,
                     "event_ts": iso(start_event + timedelta(hours=sent // 969)),
                     "injected": {"late": int(sent * 0.05), "duplicate": int(sent * 0.02)}})
    for q, (ms, sd, plateau, drop) in QUERY_PROFILE.items():
        state = 0.0
        for b in range(minutes * 12):
            ts = t0 + timedelta(seconds=5 * b + 2)
            n = int(max(0, rng.normal(rate * 5, rate * 0.25)))
            dur = max(120.0, rng.normal(ms, sd))
            state += (plateau - state) * 0.08
            docs.append({"_id": f"{q}|{run_id}|{b}", "component": q, "run_id": run_id, "batch_id": b, "ts": ts,
                         "num_input_rows": n, "input_rows_per_sec": round(n / 5, 1),
                         "processed_rows_per_sec": round(n / (dur / 1000), 1),
                         "batch_duration_ms": int(dur),
                         "num_rows_dropped_by_watermark": int(rng.poisson(drop)), "state_rows": int(state),
                         "watermark": iso(start_event + timedelta(hours=max(0, sent // 969 - 6)))})
    return docs


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--start", type=date.fromisoformat, default=date(2022, 1, 16))
    ap.add_argument("--end", type=date.fromisoformat, default=date(2022, 1, 19))
    ap.add_argument("--stream", default="replay")
    ap.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://localhost:27017"))
    ap.add_argument("--db", default="mawsim_dev", help="target database (default mawsim_dev)")
    ap.add_argument("--metrics-only", action="store_true", help="only refresh the simulated pipeline_metrics")
    args = ap.parse_args()
    if args.db == "mawsim":
        raise SystemExit("refusing to write fake documents into the real database `mawsim`")

    db = MongoClient(args.mongo_uri)[args.db]
    now = datetime.now(timezone.utc)
    db.pipeline_metrics.delete_many({"run_id": {"$regex": "^dev-"}})
    mdocs = metrics_docs(now)
    db.pipeline_metrics.insert_many(mdocs)
    db.pipeline_metrics.create_index([("component", 1), ("ts", -1)])
    print(f"{args.db}.pipeline_metrics: {len(mdocs)} simulated rows (last 30 min)")
    if args.metrics_only:
        return

    schemas, th = load_contracts()
    stations = pd.read_csv(ROOT / "data" / "stations" / "stations.csv", dtype={"station_id": str})
    df = station_hours(args.start, args.end, stations, th["lapse_rate_c_per_m"])
    f12 = windows(df, 12, args.stream)
    r24 = windows(df, 24, args.stream)
    a = th["alerts"]
    win_docs = to_window_docs(f12, "frost12h", now) + to_window_docs(r24, "rain24h", now)
    alert_docs = (to_alert_docs(f12, "frost", "hours_below_0", a["frost"]["min_hours"], "warning", "h",
                                schemas.SCHEMA_VERSION, now)
                  + to_alert_docs(f12, "severe_frost", "hours_below_m2", a["severe_frost"]["min_hours"],
                                  "severe", "h", schemas.SCHEMA_VERSION, now)
                  + to_alert_docs(r24, "heavy_rain", "rain_mm", a["heavy_rain"]["min_mm"], "warning", "mm",
                                  schemas.SCHEMA_VERSION, now))

    st_docs = [{"_id": r["station_id"], **r, "loc": {"type": "Point", "coordinates": [r["lon"], r["lat"]]}}
               for r in stations.to_dict("records")]
    for name, docs in [("stations", st_docs), ("window_aggregates", win_docs), ("alerts", alert_docs)]:
        for i in range(0, len(docs), 5000):
            db[name].bulk_write([ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in docs[i:i + 5000]])
        print(f"{args.db}.{name}: {len(docs)} documents upserted")
    db.alerts.create_index([("stream", 1), ("created_ts", -1)])
    db.window_aggregates.create_index([("station_id", 1), ("window_start", -1)])
    kinds = pd.Series([d["type"] for d in alert_docs]).value_counts().to_dict()
    print("alerts by type:", kinds)


if __name__ == "__main__":
    main()
