"""Replay NASA POWER hourly history into Kafka as if it were a live stream (T07).

For every hour in [--start, --end], in time order, one message per station is published to
`weather.hourly` (key = station_id, value = reading v1 JSON, see contracts/schemas.py).
`t2m` is the value of the station's POWER cell: the elevation correction is done in Spark (Q1).
The send rate is limited to --rate messages per second (token bucket).

Run:
    python producers/replay_producer.py --start 2021-12-15 --end 2021-12-25 --rate 2000
    python producers/replay_producer.py --parquet data/sample/power_hourly_sample.parquet \\
        --start 2021-12-01 --end 2021-12-31
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import sys
import time
from datetime import date
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from producers.common import ROOT, iso, load_contracts, make_producer, now_iso_ms  # noqa: E402

STATIONS = ROOT / "data" / "stations" / "stations.csv"
POWER_DIR = ROOT / "data" / "power" / "hourly"
VALUES = ("t2m", "rh2m", "ws2m", "precip")

log = logging.getLogger("replay_producer")


def load_hours(start: date, end: date, parquet: Path | None) -> pd.DataFrame:
    """Cell-level hourly rows with start < ts <= end + 1 day (ts = end of the hour)."""
    if parquet:
        files = [parquet]
    else:
        files = [f for y in range(start.year, end.year + 2)
                 for f in sorted((POWER_DIR / f"year={y}").glob("*.parquet"))]
    if not files:
        raise SystemExit(f"no Parquet files for {start}..{end}: run scripts/download_power.py first")
    df = pd.concat(pd.read_parquet(f) for f in files)
    lo = pd.Timestamp(start, tz="UTC")
    hi = pd.Timestamp(end, tz="UTC") + pd.Timedelta(days=1)
    df = df[(df.ts > lo) & (df.ts <= hi)]
    return df.sort_values(["ts", "cell_id"]).reset_index(drop=True)


def clean(v: float) -> float | None:
    """NaN -> None so it becomes JSON null; round to 2 decimals."""
    return None if v is None or (isinstance(v, float) and math.isnan(v)) else round(float(v), 2)


class RateLimiter:
    """Token bucket: allows `rate` messages per second on average."""

    def __init__(self, rate: float):
        self.rate = rate
        self.t0 = time.perf_counter()
        self.sent = 0

    def wait(self) -> None:
        self.sent += 1
        ahead = self.sent / self.rate - (time.perf_counter() - self.t0)
        if ahead > 0.005:
            time.sleep(ahead)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--start", type=date.fromisoformat, required=True)
    ap.add_argument("--end", type=date.fromisoformat, required=True)
    ap.add_argument("--rate", type=float, default=2000, help="messages per second (default 2000)")
    ap.add_argument("--parquet", type=Path, help="read one Parquet file instead of data/power/hourly")
    ap.add_argument("--stations-csv", type=Path, default=STATIONS)
    ap.add_argument("--bootstrap", default=None, help="Kafka bootstrap (default $KAFKA_BOOTSTRAP)")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    schemas, _ = load_contracts()
    stations = pd.read_csv(args.stations_csv, dtype={"station_id": str})
    by_cell = stations.groupby("cell_id").station_id.apply(list).to_dict()
    hours = load_hours(args.start, args.end, args.parquet)
    missing = set(by_cell) - set(hours.cell_id.unique())
    if missing:
        log.warning("no data for cells %s: their stations are skipped", sorted(missing))
    total = sum(len(by_cell.get(c, [])) for c in hours.cell_id)
    log.info("%d hours x %d stations -> %d messages at %.0f msg/s (~%.0f s)",
             hours.ts.nunique(), len(stations), total, args.rate, total / args.rate)

    producer = make_producer(args.bootstrap)
    limiter = RateLimiter(args.rate)
    sent, last_log, t_start = 0, time.perf_counter(), time.perf_counter()
    try:
        for row in hours.itertuples(index=False):
            ts = iso(row.ts.to_pydatetime())
            values = {k: clean(getattr(row, k)) for k in VALUES}
            for sid in by_cell.get(row.cell_id, []):
                msg = {"schema_version": schemas.SCHEMA_VERSION, "event_id": f"{sid}|{ts}",
                       "station_id": sid, "ts": ts, "interval_h": 1.0, **values,
                       "source": "power", "ingest_ts": now_iso_ms(), "inject": None}
                while True:
                    try:
                        producer.produce(schemas.TOPIC_HOURLY, key=sid, value=json.dumps(msg))
                        break
                    except BufferError:  # local queue full: let it drain
                        producer.poll(0.1)
                producer.poll(0)
                sent += 1
                limiter.wait()
            if time.perf_counter() - last_log >= 5:
                elapsed = time.perf_counter() - t_start
                log.info("sent %d (%.0f msg/s), event time %s", sent, sent / elapsed, ts)
                last_log = time.perf_counter()
    except KeyboardInterrupt:
        log.info("stopped by user")
    finally:
        producer.flush(30)
        elapsed = time.perf_counter() - t_start
        log.info("done: %d messages in %.1f s (%.0f msg/s)", sent, elapsed, sent / max(elapsed, 1e-9))


if __name__ == "__main__":
    main()
