"""Check that a short replay reached MongoDB (T25, used by `scripts/run_all.sh --smoke`).

Counts documents whose event time falls in the replayed days, so leftovers from older runs
outside that range do not make a broken pipeline look healthy.

Modes:
    streaming  the real jobs (streaming/, Ansam): readings_hourly, window_aggregates, alerts in db `mawsim`
    fallback   smoke/smoke_stream.py (used until streaming/ is integrated): windows in db `mawsim_smoke`

Exit code 0 when every required check passes, 1 otherwise.

Run:
    python scripts/smoke_check.py --mode fallback --start 2022-01-17 --end 2022-01-18
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
N_STATIONS = 969


def expected_messages(start: date, end: date, n_stations: int = N_STATIONS) -> int:
    """One message per station and hour, both days inclusive (same as the replay producer)."""
    return n_stations * 24 * ((end - start).days + 1)


def latest_run_summary(runs_dir: Path = ROOT / "runs") -> dict | None:
    files = sorted(runs_dir.glob("replay-*.json"))
    return json.loads(files[-1].read_text()) if files else None


def evaluate(mode: str, counts: dict, expected: int, sent: int | None) -> list[tuple[str, str, bool, bool]]:
    """Rows of (check, value, ok, required). Pure, so it is unit-tested without MongoDB."""
    rows = []
    if sent is not None:
        rows.append(("producer messages sent", f"{sent:,} / {expected:,}", sent >= expected, True))
    if mode == "streaming":
        r = counts.get("readings_hourly", 0)
        rows.append(("readings_hourly in range", f"{r:,} ({r / expected:.0%} of expected)", r > 0, True))
        w = counts.get("window_aggregates", 0)
        rows.append(("window_aggregates in range", f"{w:,}", w > 0, True))
        a = counts.get("alerts", 0)
        rows.append(("alerts in range", f"{a:,}", a > 0, False))
    elif mode == "fallback":
        w = counts.get("windows", 0)
        rows.append(("mawsim_smoke.windows in range", f"{w:,}", w > 0, True))
        f = counts.get("frost_windows", 0)
        rows.append(("windows with frost hours", f"{f:,}", f > 0, False))
    else:
        raise ValueError(f"unknown mode {mode!r}")
    return rows


def mongo_counts(mode: str, start: date, end: date, uri: str) -> dict:
    from pymongo import MongoClient
    client = MongoClient(uri, serverSelectionTimeoutMS=5000)
    lo = datetime.combine(start, time(), tzinfo=timezone.utc)
    hi = datetime.combine(end + timedelta(days=1), time(), tzinfo=timezone.utc)
    if mode == "streaming":
        db = client[os.getenv("MONGO_DB", "mawsim")]
        win = {"stream": "replay", "window_start": {"$gte": lo - timedelta(hours=23), "$lt": hi}}
        return {"readings_hourly": db.readings_hourly.count_documents(
                    {"stream": "replay", "ts": {"$gte": lo, "$lt": hi}}),
                "window_aggregates": db.window_aggregates.count_documents(win),
                "alerts": db.alerts.count_documents(win)}
    db = client["mawsim_smoke"]
    win = {"window_start": {"$gte": lo - timedelta(hours=11), "$lt": hi}}
    return {"windows": db.windows.count_documents(win),
            "frost_windows": db.windows.count_documents({**win, "hours_below_0": {"$gt": 0}})}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--mode", choices=["streaming", "fallback"], required=True)
    ap.add_argument("--start", type=date.fromisoformat, required=True)
    ap.add_argument("--end", type=date.fromisoformat, required=True)
    ap.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://localhost:27017"))
    args = ap.parse_args()

    expected = expected_messages(args.start, args.end)
    run = latest_run_summary()
    sent = run["messages_sent"] if run and run.get("start") == str(args.start) else None
    rows = evaluate(args.mode, mongo_counts(args.mode, args.start, args.end, args.mongo_uri), expected, sent)

    width = max(len(r[0]) for r in rows)
    print(f"\nSmoke check ({args.mode}, {args.start} → {args.end}):")
    for name, value, ok, required in rows:
        mark = "PASS" if ok else ("FAIL" if required else "warn")
        print(f"  [{mark}] {name:<{width}}  {value}")
    failed = [r for r in rows if r[3] and not r[2]]
    print("  result:", "PASS" if not failed else f"FAIL ({len(failed)} required check(s))")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
