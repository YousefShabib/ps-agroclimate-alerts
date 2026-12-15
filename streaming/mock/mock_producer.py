"""Mock producer (development only): fake READING_SCHEMA messages with cold nights, rain, late and duplicate rows.

  python mock/mock_producer.py --hours 48
  python mock/mock_producer.py --hours 72 --rate 500 --late-rate 0.05 --max-delay-h 6 --dup-rate 0.02
"""
import argparse
import csv
import json
import math
import os
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Producer

HERE = Path(__file__).resolve().parent


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def cell_temp(cell_offset: float, day_idx: int, hour: int, rng: random.Random) -> float:
    """Daily cycle around 5 C (min ~ -1 C at 21:00 UTC); every 3rd day is a cold wave (-5 C)."""
    t = 5.0 + 6.0 * math.sin(2 * math.pi * (hour - 9) / 24.0) + cell_offset
    if day_idx % 3 == 1:
        t -= 5.0
    return round(t + rng.uniform(-0.3, 0.3), 2)



def main():
    ap = argparse.ArgumentParser(description="Mock weather.hourly producer")
    ap.add_argument("--stations-csv", default=str(HERE / "mock_stations.csv"))
    ap.add_argument("--start", default="2021-12-15")
    ap.add_argument("--hours", type=int, default=72)
    ap.add_argument("--rate", type=float, default=0, help="events per second (0 = as fast as possible)")
    ap.add_argument("--late-rate", type=float, default=0.0)
    ap.add_argument("--max-delay-h", type=float, default=6.0)
    ap.add_argument("--dup-rate", type=float, default=0.0)
    ap.add_argument("--topic", default="weather.hourly")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    a = ap.parse_args()

    rng = random.Random(a.seed)
    with open(a.stations_csv, newline="", encoding="utf-8") as f:
        stations = list(csv.DictReader(f))
    cell_off = {s["cell_id"]: rng.uniform(-1.0, 1.0) for s in stations}
    prod = Producer({"bootstrap.servers": a.bootstrap, "linger.ms": 20})
    start = datetime.strptime(a.start, "%Y-%m-%d")
    pending = []
    sent = dups = lates = 0
    per_msg = 1.0 / a.rate if a.rate > 0 else 0.0

    def send(sid, msg):
        nonlocal sent
        prod.produce(a.topic, key=sid, value=json.dumps(msg))
        sent += 1
        prod.poll(0)
        if per_msg and sent % 50 == 0:
            time.sleep(per_msg * 50)

    for h in range(a.hours):
        ts = start + timedelta(hours=h)
        for item in [p for p in pending if p[0] <= h]:
            send(item[1], item[2]); pending.remove(item)
        day_idx, hour = h // 24, ts.hour
        raining = (day_idx % 3 == 2) and 6 <= hour <= 14
        for s in stations:
            sid = s["station_id"]
            msg = {"schema_version": 1, "event_id": f"{sid}|{iso(ts)}", "station_id": sid, "ts": iso(ts),
                   "interval_h": 1.0, "t2m": cell_temp(cell_off[s["cell_id"]], day_idx, hour, rng),
                   "rh2m": round(rng.uniform(55, 95), 1), "ws2m": round(rng.uniform(0.5, 5), 1),
                   "precip": round(rng.uniform(1.5, 3.5), 2) if raining else 0.0, "source": "mock",
                   "ingest_ts": now_iso(), "inject": None}
            if rng.random() < a.late_rate:
                msg["inject"] = "late"; lates += 1
                delay = max(1, int(rng.uniform(1, a.max_delay_h)))
                pending.append((h + delay, sid, msg))
                continue
            send(sid, msg)
            if rng.random() < a.dup_rate:
                d = dict(msg); d["inject"] = "duplicate"; d["ingest_ts"] = now_iso(); dups += 1
                send(sid, d)
    for item in pending:
        send(item[1], item[2])
    prod.flush()
    uniq = len(stations) * a.hours
    print(f"sent {sent} messages to {a.topic}: {uniq} unique readings, {dups} duplicates, {lates} late")


if __name__ == "__main__":
    main()

