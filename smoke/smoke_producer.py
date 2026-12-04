"""ENVIRONMENT SMOKE TEST ONLY - not project code. Sends fake readings v1 to weather.hourly.
Run: python smoke/smoke_producer.py --hours 48 --stations 20
"""
import argparse, json, math, random, sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from contracts.schemas import SCHEMA_VERSION, TOPIC_HOURLY  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--hours", type=int, default=48)
ap.add_argument("--stations", type=int, default=20)
ap.add_argument("--bootstrap", default="localhost:9092")
a = ap.parse_args()

p = Producer({"bootstrap.servers": a.bootstrap, "linger.ms": 20})
start = datetime(2021, 12, 20, tzinfo=timezone.utc)
iso = lambda d: d.strftime("%Y-%m-%dT%H:%M:%SZ")
n = 0
for h in range(a.hours):
    ts = start + timedelta(hours=h)
    for s in range(1, a.stations + 1):
        sid = f"S{s:04d}"
        t = 4 - 6 * math.cos(2 * math.pi * (h % 24) / 24) + random.uniform(-1, 1)  # cold nights
        msg = {"schema_version": SCHEMA_VERSION, "event_id": f"{sid}|{iso(ts)}", "station_id": sid,
               "ts": iso(ts), "interval_h": 1.0, "t2m": round(t, 2), "rh2m": 80.0, "ws2m": 2.0,
               "precip": 0.0, "source": "mock", "ingest_ts": iso(datetime.now(timezone.utc)),
               "inject": None}
        p.produce(TOPIC_HOURLY, key=sid, value=json.dumps(msg))
        n += 1
    p.poll(0)
p.flush()
print(f"sent {n} messages to {TOPIC_HOURLY}")
