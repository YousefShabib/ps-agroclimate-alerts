"""Fill a DEVELOPMENT database with contract-shaped documents so the dashboard can be built and
tested before the streaming jobs (Ansam's Q2) write real ones (T16).

It mimics Q2 in pandas on the committed sample: lapse-corrected t2m per station, 12 h windows
sliding by 1 h (frost) and 24 h windows (heavy rain), thresholds from contracts/thresholds.yaml.
Documents follow docs/CONTRACTS.md §4 exactly (same _id formats, BSON dates).

It writes to the database `mawsim_dev` by default, never to `mawsim`, so it cannot mix with real
pipeline output. Run the dashboard against it with MONGO_DB=mawsim_dev.

Run:
    python dashboard/seed_dev_data.py                       # 16-19 Jan 2022, db mawsim_dev
    MONGO_DB=mawsim_dev streamlit run dashboard/app.py
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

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


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--start", type=date.fromisoformat, default=date(2022, 1, 16))
    ap.add_argument("--end", type=date.fromisoformat, default=date(2022, 1, 19))
    ap.add_argument("--stream", default="replay")
    ap.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://localhost:27017"))
    ap.add_argument("--db", default="mawsim_dev", help="target database (default mawsim_dev)")
    args = ap.parse_args()
    if args.db == "mawsim":
        raise SystemExit("refusing to write fake documents into the real database `mawsim`")

    schemas, th = load_contracts()
    stations = pd.read_csv(ROOT / "data" / "stations" / "stations.csv", dtype={"station_id": str})
    df = station_hours(args.start, args.end, stations, th["lapse_rate_c_per_m"])
    now = datetime.now(timezone.utc)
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

    db = MongoClient(args.mongo_uri)[args.db]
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
