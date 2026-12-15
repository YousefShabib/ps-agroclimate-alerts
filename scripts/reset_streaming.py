"""Remove the streaming output of one stream from MongoDB, before a demo or a new official replay.

Deletes the documents of that stream from the collections Q1-Q4 write (readings_hourly, window_aggregates,
alerts, station_state, governorate_windows) and the stream's rows in pipeline_metrics. The batch
collections (season_vs_normal, trends, pds_metrics) and `stations` are never touched.

Without --yes it only prints what it would delete (dry run).

    python scripts/reset_streaming.py                    # dry run, replay stream, db mawsim
    python scripts/reset_streaming.py --yes              # delete
    python scripts/reset_streaming.py --stream live --db mawsim_dev --yes

After a reset, start the jobs on new checkpoints (`./scripts/run_all.sh --fresh ...`), so Q1's Bloom
filter does not drop the replayed readings as duplicates.
"""
from __future__ import annotations

import argparse
import os

from pymongo import MongoClient

STREAM_COLLECTIONS = ["readings_hourly", "window_aggregates", "alerts", "station_state", "governorate_windows"]
NEVER = {"stations", "season_vs_normal", "trends", "pds_metrics"}


def metrics_filter(stream: str) -> dict:
    """pipeline_metrics rows of one stream: its producers and its Spark queries (Q1-replay, Q2-frost12h-replay,
    Q1-replay-counters, ...)."""
    producers = ["replay_producer"] if stream == "replay" else ["live_producer", "forecast_producer"]
    suffix = "replay" if stream == "replay" else "(live|forecast)"
    return {"$or": [{"component": {"$in": producers}},
                    {"component": {"$regex": f"^Q\\d+(-[A-Za-z0-9]+)*-{suffix}(-counters)?$"}}]}


def plan(db, stream: str) -> list[tuple[str, dict, int]]:
    out = []
    for c in STREAM_COLLECTIONS:
        q = {"stream": {"$in": [stream, "forecast"]}} if (stream == "live" and c == "alerts") else {"stream": stream}
        out.append((c, q, db[c].count_documents(q)))
    q = metrics_filter(stream)
    out.append(("pipeline_metrics", q, db.pipeline_metrics.count_documents(q)))
    assert not NEVER & {c for c, _, _ in out}
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--stream", choices=["replay", "live"], default="replay")
    ap.add_argument("--db", default=os.getenv("MONGO_DB", "mawsim"))
    ap.add_argument("--uri", default=os.getenv("MONGO_URI", "mongodb://localhost:27017"))
    ap.add_argument("--yes", action="store_true", help="really delete (default: dry run)")
    a = ap.parse_args()
    db = MongoClient(a.uri, serverSelectionTimeoutMS=3000)[a.db]
    rows = plan(db, a.stream)
    for c, _, n in rows:
        print(f"{a.db}.{c:20s} {n:>12,} documents of stream '{a.stream}'")
    if not a.yes:
        print("dry run: nothing deleted (add --yes to delete)")
        return
    for c, q, _ in rows:
        db[c].delete_many(q)
    print(f"deleted; batch collections and stations kept ({', '.join(sorted(NEVER))})")


if __name__ == "__main__":
    main()
