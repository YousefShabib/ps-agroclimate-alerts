"""T29: compares two MongoDB databases: a baseline run and a run that was killed and restarted.

  python scripts/compare_runs.py --base mawsim_base --restart mawsim_restart \
      --stations-csv mock/mock_stations.csv --start 2021-12-15 --hours 240

Prints a table. Exit code 0 only if the restarted run has no missing and no extra readings and the same
number of windows and alerts as the baseline.
"""
import argparse
import csv
import os
import sys
from datetime import datetime, timedelta

from pymongo import MongoClient


def expected_ids(csv_path, start, hours):
    """The _id of every unique reading the mock producer sends: <station>|<ts>|replay."""
    with open(csv_path, newline="", encoding="utf-8") as f:
        sids = [r["station_id"] for r in csv.DictReader(f)]
    t0 = datetime.strptime(start, "%Y-%m-%d")
    return {f"{s}|{(t0 + timedelta(hours=h)).strftime('%Y-%m-%dT%H:%M:%SZ')}|replay"
            for s in sids for h in range(hours)}


def stats(client, db, expected):
    d = client[db]
    got = {x["_id"] for x in d.readings_hourly.find({}, {"_id": 1})}
    return {"readings_hourly": len(got),
            "missing_readings": len(expected - got),
            "extra_readings": len(got - expected),
            "window_aggregates": d.window_aggregates.count_documents({}),
            "alerts": d.alerts.count_documents({})}


def main():
    ap = argparse.ArgumentParser(description="Compare a baseline run with a killed-and-restarted run.")
    ap.add_argument("--base", default="mawsim_base")
    ap.add_argument("--restart", default="mawsim_restart")
    ap.add_argument("--stations-csv", default="mock/mock_stations.csv")
    ap.add_argument("--start", default="2021-12-15")
    ap.add_argument("--hours", type=int, default=240)
    ap.add_argument("--clean-base", type=int, default=None, help="messages in weather.clean.replay after the baseline")
    ap.add_argument("--clean-restart", type=int, default=None, help="same, after the restarted run")
    a = ap.parse_args()

    client = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017"))
    expected = expected_ids(a.stations_csv, a.start, a.hours)
    base, rest = stats(client, a.base, expected), stats(client, a.restart, expected)

    print(f"unique readings the producer sent: {len(expected)}")
    print(f"{'metric':22s}{'baseline':>10s}{'restart':>10s}   result")
    ok = True
    for k in base:
        if k in ("missing_readings", "extra_readings"):
            good = rest[k] == 0
        else:
            good = base[k] == rest[k]
        ok = ok and good
        print(f"{k:22s}{base[k]:>10d}{rest[k]:>10d}   {'OK' if good else 'DIFFERENT'}")
    if a.clean_base is not None and a.clean_restart is not None:
        extra = a.clean_restart - a.clean_base
        print(f"clean Kafka topic: baseline {a.clean_base}, restart {a.clean_restart} "
              f"({extra:+d}; > 0 means a batch was re-sent after the kill: Kafka is at-least-once)")
    print("RESULT:", "PASS (no missing, no duplicate documents)" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()

