"""Remove the streaming output of one stream from MongoDB, before a demo or a new official replay.

Deletes the documents of that stream from the collections Q1-Q4 write (readings_hourly, window_aggregates,
alerts, station_state, governorate_windows) and the stream's rows in pipeline_metrics. The batch
collections (season_vs_normal, trends, pds_metrics) and `stations` are never touched.

With --from/--to only documents whose event time falls in [from, to) are deleted (station_state, which
has no event time, is then kept), and --metrics-before limits pipeline_metrics to rows written before
that time. Without --yes it only prints what it would delete (dry run).

    python scripts/reset_streaming.py                    # dry run, replay stream, db mawsim
    python scripts/reset_streaming.py --from 2021-11-01 --to 2022-04-01 --metrics-before 2026-12-15T05:32:00Z --yes
                                                         # only the Jan 2022 test runs, keep the 2007-08 replay
    python scripts/reset_streaming.py --yes              # delete
    python scripts/reset_streaming.py --stream live --db mawsim_dev --yes

After a reset, start the jobs on new checkpoints (`./scripts/run_all.sh --fresh ...`), so Q1's Bloom
filter does not drop the replayed readings as duplicates.
"""
from __future__ import annotations

import argparse
import os
from datetime import datetime

from pymongo import MongoClient

STREAM_COLLECTIONS = ["readings_hourly", "window_aggregates", "alerts", "station_state", "governorate_windows"]
NEVER = {"stations", "season_vs_normal", "trends", "pds_metrics"}
EVENT_TIME = {"readings_hourly": "ts", "window_aggregates": "window_start", "alerts": "window_start",
              "governorate_windows": "window_start"}     # station_state has none


def metrics_filter(stream: str) -> dict:
    """pipeline_metrics rows of one stream: its producers and its Spark queries (Q1-replay, Q2-frost12h-replay,
    Q1-replay-counters, ...)."""
    producers = ["replay_producer"] if stream == "replay" else ["live_producer", "forecast_producer"]
    suffix = "replay" if stream == "replay" else "(live|forecast)"
    return {"$or": [{"component": {"$in": producers}},
                    {"component": {"$regex": f"^Q\\d+(-[A-Za-z0-9]+)*-{suffix}(-counters)?$"}}]}


def plan(db, stream: str, t_from: datetime | None = None, t_to: datetime | None = None,
         metrics_before: datetime | None = None) -> list[tuple[str, dict, int]]:
    ranged = t_from is not None or t_to is not None
    rng = {k: v for k, v in (("$gte", t_from), ("$lt", t_to)) if v is not None}
    out = []
    for c in STREAM_COLLECTIONS:
        if ranged and c not in EVENT_TIME:
            continue
        q = {"stream": {"$in": [stream, "forecast"]}} if (stream == "live" and c == "alerts") else {"stream": stream}
        if ranged:
            q[EVENT_TIME[c]] = rng
        out.append((c, q, db[c].count_documents(q)))
    q = metrics_filter(stream)
    if metrics_before is not None:
        q = {"$and": [q, {"ts": {"$lt": metrics_before}}]}
    out.append(("pipeline_metrics", q, db.pipeline_metrics.count_documents(q)))
    assert not NEVER & {c for c, _, _ in out}
    return out


def _ts(v: str) -> datetime:
    return datetime.fromisoformat(v.replace("Z", "+00:00")).replace(tzinfo=None)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--stream", choices=["replay", "live"], default="replay")
    ap.add_argument("--db", default=os.getenv("MONGO_DB", "mawsim"))
    ap.add_argument("--uri", default=os.getenv("MONGO_URI", "mongodb://localhost:27017"))
    ap.add_argument("--from", dest="t_from", type=_ts, help="event time from (UTC date or ISO time)")
    ap.add_argument("--to", dest="t_to", type=_ts, help="event time before (UTC date or ISO time)")
    ap.add_argument("--metrics-before", type=_ts, help="only pipeline_metrics rows written before this time")
    ap.add_argument("--yes", action="store_true", help="really delete (default: dry run)")
    a = ap.parse_args()
    db = MongoClient(a.uri, serverSelectionTimeoutMS=3000)[a.db]
    rows = plan(db, a.stream, a.t_from, a.t_to, a.metrics_before)
    if a.t_from or a.t_to:
        print(f"event time in [{a.t_from or '-'}, {a.t_to or '-'}); station_state kept")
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
