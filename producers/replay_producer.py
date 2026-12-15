"""Replay NASA POWER hourly history into Kafka as if it were a live stream (T07 v1, T13 v2).

For every hour in [--start, --end], in time order, one message per station is published to
`weather.hourly` (key = station_id, value = reading v1 JSON, see contracts/schemas.py).
`t2m` is the value of the station's POWER cell: the elevation correction is done in Spark (Q1).
The send rate is limited to --rate messages per second (token bucket).

Experiments (v2):
  --dup-rate p        re-send a message (same event_id, inject="duplicate") 0-200 messages later
  --late-rate p       hold a message back and send it once the replay has advanced
  --max-delay-h D     U(1, D) event-hours (inject="late")
  The ground truth goes to runs/<run_id>.json (counts) and runs/<run_id>_injected.csv (ids).

Control (v2): a background consumer of `control.replay` (group replay-control, latest offsets)
handles {"command": "set_rate"|"pause"|"resume"|"jump", "rate": int, "to_ts": iso}.
Every 10 s a `pipeline_metrics` row (component=replay_producer) is upserted into MongoDB.

Run:
    python producers/replay_producer.py --start 2022-01-16 --end 2022-01-19 --rate 2000
    python producers/replay_producer.py --start 2021-11-01 --end 2022-03-31 --rate 5000 \\
        --late-rate 0.05 --max-delay-h 6 --dup-rate 0.02 --seed 42
    python producers/replay_producer.py --parquet data/sample/power_hourly_sample.parquet \\
        --start 2021-12-01 --end 2021-12-31
"""
from __future__ import annotations

import argparse
import csv
import heapq
import json
import logging
import math
import os
import random
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from producers.common import (  # noqa: E402
    ROOT, iso, load_contracts, make_producer, metrics_sink, now_iso_ms,
)

STATIONS = ROOT / "data" / "stations" / "stations.csv"
POWER_DIR = ROOT / "data" / "power" / "hourly"
SAMPLE = ROOT / "data" / "sample" / "power_hourly_sample.parquet"
RUNS_DIR = ROOT / "runs"
VALUES = ("t2m", "rh2m", "ws2m", "precip")
DUP_MAX_GAP = 200          # a duplicate is re-sent 0..200 messages after the original
METRICS_EVERY_S = 10

log = logging.getLogger("replay_producer")


# ---------------------------------------------------------------- data ---------------------
def load_hours(start: date, end: date, parquet: Path | None, power_dir: Path = POWER_DIR,
               sample: Path = SAMPLE) -> pd.DataFrame:
    """Cell-level hourly rows with start < ts <= end + 1 day (ts = end of the hour)."""
    lo = pd.Timestamp(start, tz="UTC")
    hi = pd.Timestamp(end, tz="UTC") + pd.Timedelta(days=1)
    if parquet:
        files = [parquet]
    else:
        files = [f for y in range(start.year, end.year + 2)
                 for f in sorted((power_dir / f"year={y}").glob("*.parquet"))]
    if not files and sample.exists():
        # fresh clone without the full history: the committed sample (Nov 2021 - Mar 2022) covers the
        # smoke and demo days, so use it when the whole range is inside it
        cover = pd.read_parquet(sample, columns=["ts"]).ts
        if cover.min() <= lo + pd.Timedelta(hours=1) and cover.max() >= hi:
            log.info("data/power/hourly has no files for this range: using the committed sample %s",
                     sample.relative_to(ROOT) if sample.is_relative_to(ROOT) else sample)
            files = [sample]
    if not files:
        raise SystemExit(f"no Parquet files for {start}..{end} in {power_dir}. The committed sample only covers "
                         "2021-11-01 -> 2022-03-31. Get the full history (README, 'Full history'): unzip the "
                         "Google Drive copy into data/power/, or run scripts/download_power.py --years 2001-2026")
    df = pd.concat(pd.read_parquet(f) for f in files)
    df = df[(df.ts > lo) & (df.ts <= hi)]
    return df.sort_values(["ts", "cell_id"]).reset_index(drop=True)


def clean(v: float) -> float | None:
    """NaN -> None so it becomes JSON null; round to 2 decimals."""
    return None if v is None or (isinstance(v, float) and math.isnan(v)) else round(float(v), 2)


def hour_messages(hours: pd.DataFrame, by_cell: dict[str, list[str]], schema_version: int):
    """[(ts datetime, [message dict, ...]), ...] in time order; ingest_ts is set when sent."""
    out = []
    for ts, grp in hours.groupby("ts", sort=True):
        ts_s = iso(ts.to_pydatetime())
        msgs = []
        for row in grp.itertuples(index=False):
            values = {k: clean(getattr(row, k)) for k in VALUES}
            for sid in by_cell.get(row.cell_id, []):
                msgs.append({"schema_version": schema_version, "event_id": f"{sid}|{ts_s}",
                             "station_id": sid, "ts": ts_s, "interval_h": 1.0, **values,
                             "source": "power", "ingest_ts": None, "inject": None})
        out.append((ts.to_pydatetime(), msgs))
    return out


# ---------------------------------------------------------------- rate ---------------------
class RateLimiter:
    """Token bucket: allows `rate` messages per second on average. The rate can change live."""

    def __init__(self, rate: float):
        self.set_rate(rate)

    def set_rate(self, rate: float) -> None:
        self.rate = max(float(rate), 1.0)
        self.t0 = time.perf_counter()
        self.sent = 0

    def wait(self) -> None:
        self.sent += 1
        ahead = self.sent / self.rate - (time.perf_counter() - self.t0)
        if ahead > 0.005:
            time.sleep(ahead)


# ---------------------------------------------------------------- injection ----------------
class Injector:
    """Late and duplicate injection with a known ground truth (no Kafka inside, so it is testable).

    offer(msg, event_hour) decides what happens to one original message and returns the messages
    to send now. A late message is held until the replay reaches its release hour; a duplicate is
    re-sent after `gap` more messages. drain() returns everything still held at the end.
    """

    def __init__(self, dup_rate: float = 0.0, late_rate: float = 0.0, max_delay_h: float = 6.0,
                 seed: int | None = None):
        if not (0 <= dup_rate <= 1 and 0 <= late_rate <= 1):
            raise ValueError("rates must be in [0, 1]")
        if late_rate > 0 and max_delay_h < 1:
            raise ValueError("--max-delay-h must be >= 1")
        self.dup_rate, self.late_rate, self.max_delay_h = dup_rate, late_rate, max_delay_h
        self.rng = random.Random(seed)
        self.n_out = 0                                # messages handed out so far
        self._late: list[tuple[float, int, dict]] = []  # heap (release_epoch_h, seq, msg)
        self._dups: list[tuple[int, int, dict]] = []    # heap (send_at_n_out, seq, msg)
        self._seq = 0
        self.counts = {"original": 0, "late": 0, "duplicate": 0}
        self.truth: list[tuple[str, str, float]] = []   # (event_id, inject, delay_h or gap)

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def offer(self, msg: dict, event_hour: datetime) -> list[dict]:
        now_h = event_hour.timestamp() / 3600
        out = self._due(now_h)
        self.counts["original"] += 1
        if self.late_rate and self.rng.random() < self.late_rate:
            delay = self.rng.uniform(1.0, self.max_delay_h)
            late = {**msg, "inject": "late"}
            heapq.heappush(self._late, (now_h + delay, self._next_seq(), late))
            self.counts["late"] += 1
            self.truth.append((msg["event_id"], "late", round(delay, 3)))
        else:
            out.append(msg)
            if self.dup_rate and self.rng.random() < self.dup_rate:
                gap = self.rng.randint(0, DUP_MAX_GAP)
                dup = {**msg, "inject": "duplicate"}
                heapq.heappush(self._dups, (self.n_out + len(out) + gap, self._next_seq(), dup))
                self.counts["duplicate"] += 1
                self.truth.append((msg["event_id"], "duplicate", gap))
        self.n_out += len(out)
        return out + self._due_dups()

    def _due(self, now_h: float) -> list[dict]:
        out = []
        while self._late and self._late[0][0] <= now_h:
            out.append(heapq.heappop(self._late)[2])
        return out

    def _due_dups(self) -> list[dict]:
        out = []
        while self._dups and self._dups[0][0] <= self.n_out:
            out.append(heapq.heappop(self._dups)[2])
            self.n_out += 1
        return out

    def drain(self) -> list[dict]:
        out = [m for _, _, m in sorted(self._late)] + [m for _, _, m in sorted(self._dups)]
        self._late, self._dups = [], []
        self.n_out += len(out)
        return out

    @property
    def pending(self) -> int:
        return len(self._late) + len(self._dups)


# ---------------------------------------------------------------- control ------------------
@dataclass
class ReplayState:
    """Shared between the send loop and the control thread."""
    rate: float
    paused: bool = False
    jump_to: datetime | None = None
    rate_changed: bool = False
    started: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    lock: threading.Lock = field(default_factory=threading.Lock)


def parse_ts(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(timezone.utc)


def apply_command(state: ReplayState, cmd: dict) -> str:
    """Apply one control.replay command; return a short description (or why it was ignored)."""
    name = cmd.get("command")
    issued = cmd.get("issued_ts")
    if issued and parse_ts(issued) < state.started:
        return f"ignored stale {name} issued {issued} before this run"
    with state.lock:
        if name == "set_rate":
            if not cmd.get("rate") or int(cmd["rate"]) <= 0:
                return "ignored set_rate without a positive rate"
            state.rate, state.rate_changed = float(cmd["rate"]), True
            return f"rate -> {int(state.rate)} msg/s"
        if name == "pause":
            state.paused = True
            return "paused"
        if name == "resume":
            state.paused = False
            return "resumed"
        if name == "jump":
            if not cmd.get("to_ts"):
                return "ignored jump without to_ts"
            state.jump_to = parse_ts(cmd["to_ts"])
            return f"jump -> {cmd['to_ts']}"
    return f"ignored unknown command {name!r}"


def control_loop(state: ReplayState, bootstrap: str | None, topic: str, stop: threading.Event):
    """Background thread: consume control.replay and apply commands to `state`."""
    from confluent_kafka import Consumer
    c = Consumer({"bootstrap.servers": bootstrap or os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
                  "group.id": "replay-control", "auto.offset.reset": "latest",
                  "enable.auto.commit": True})
    c.subscribe([topic])
    try:
        while not stop.is_set():
            m = c.poll(0.5)
            if m is None or m.error():
                continue
            try:
                log.info("control: %s", apply_command(state, json.loads(m.value())))
            except (ValueError, TypeError) as e:
                log.warning("control: bad message %r (%s)", m.value()[:200], e)
    finally:
        c.close()


# ---------------------------------------------------------------- metrics ------------------
def metrics_doc(run_id: str, batch_id: int, *, sent: int, sent_interval: int, interval_s: float,
                rate: float, event_ts: str | None, paused: bool, injector: Injector,
                replay_range: tuple[str, str] | None = None) -> dict:
    """One pipeline_metrics row (docs/CONTRACTS.md §4), _id = component|run_id|batch_id."""
    return {"_id": f"replay_producer|{run_id}|{batch_id}", "component": "replay_producer",
            "run_id": run_id, "batch_id": batch_id, "ts": datetime.now(timezone.utc),
            "num_input_rows": sent_interval,
            "input_rows_per_sec": round(sent_interval / interval_s, 1) if interval_s > 0 else 0.0,
            "sent": sent, "target_rate": rate, "event_ts": event_ts, "paused": paused,
            "injected": {"late": injector.counts["late"], "duplicate": injector.counts["duplicate"]},
            "pending_injected": injector.pending,
            # first and last event hour of this run: the dashboard limits "jump" to this range
            "replay_start": replay_range[0] if replay_range else None,
            "replay_end": replay_range[1] if replay_range else None}


def write_run_summary(run_id: str, args: argparse.Namespace, injector: Injector, sent: int,
                      t_start: datetime, t_end: datetime, runs_dir: Path = RUNS_DIR) -> Path:
    runs_dir.mkdir(parents=True, exist_ok=True)
    truth_csv = runs_dir / f"{run_id}_injected.csv"
    with truth_csv.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["event_id", "inject", "delay_h_or_gap_msgs"])
        w.writerows(injector.truth)
    summary = {"run_id": run_id, "topic": "weather.hourly",
               "start": str(args.start), "end": str(args.end), "rate": args.rate,
               "dup_rate": args.dup_rate, "late_rate": args.late_rate,
               "max_delay_h": args.max_delay_h, "seed": args.seed,
               "started_ts": iso(t_start), "finished_ts": iso(t_end),
               "messages_sent": sent, "originals": injector.counts["original"],
               "injected": {"late": injector.counts["late"],
                            "duplicate": injector.counts["duplicate"]},
               "distinct_event_ids": injector.counts["original"],
               "truth_csv": truth_csv.name}
    path = runs_dir / f"{run_id}.json"
    path.write_text(json.dumps(summary, indent=2))
    return path


# ---------------------------------------------------------------- main ---------------------
def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--start", type=date.fromisoformat, required=True)
    ap.add_argument("--end", type=date.fromisoformat, required=True)
    ap.add_argument("--rate", type=float, default=2000, help="messages per second (default 2000)")
    ap.add_argument("--dup-rate", type=float, default=0.0, help="share of messages re-sent as duplicates")
    ap.add_argument("--late-rate", type=float, default=0.0, help="share of messages sent late")
    ap.add_argument("--max-delay-h", type=float, default=6.0, help="late delay is U(1, D) event-hours")
    ap.add_argument("--seed", type=int, default=None, help="random seed for injection (reproducible runs)")
    ap.add_argument("--parquet", type=Path, help="read one Parquet file instead of data/power/hourly")
    ap.add_argument("--stations-csv", type=Path, default=STATIONS)
    ap.add_argument("--bootstrap", default=None, help="Kafka bootstrap (default $KAFKA_BOOTSTRAP)")
    ap.add_argument("--no-control", action="store_true", help="do not listen to control.replay")
    ap.add_argument("--no-metrics", action="store_true", help="do not write pipeline_metrics")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    schemas, _ = load_contracts()
    stations = pd.read_csv(args.stations_csv, dtype={"station_id": str})
    by_cell = stations.groupby("cell_id").station_id.apply(list).to_dict()
    hours = load_hours(args.start, args.end, args.parquet)
    missing = set(by_cell) - set(hours.cell_id.unique())
    if missing:
        log.warning("no data for cells %s: their stations are skipped", sorted(missing))
    plan = hour_messages(hours, by_cell, schemas.SCHEMA_VERSION)
    hour_list = [h for h, _ in plan]
    replay_range = (iso(hour_list[0]), iso(hour_list[-1])) if hour_list else None
    total = sum(len(m) for _, m in plan)
    t_start = datetime.now(timezone.utc)
    run_id = "replay-" + t_start.strftime("%Y%m%dT%H%M%SZ")
    log.info("run %s: %d hours x %d stations -> %d messages at %.0f msg/s (~%.0f s)",
             run_id, len(plan), len(stations), total, args.rate, total / args.rate)

    injector = Injector(args.dup_rate, args.late_rate, args.max_delay_h, args.seed)
    state = ReplayState(rate=args.rate)
    stop = threading.Event()
    if not args.no_control:
        threading.Thread(target=control_loop, daemon=True,
                         args=(state, args.bootstrap, schemas.TOPIC_CONTROL, stop)).start()
    metrics = None if args.no_metrics else metrics_sink()

    producer = make_producer(args.bootstrap)
    limiter = RateLimiter(args.rate)
    sent = 0
    t0 = last_log = last_metrics = time.perf_counter()
    sent_at_metrics, batch_id, event_ts = 0, 0, None

    def send(msg: dict) -> None:
        nonlocal sent
        msg["ingest_ts"] = now_iso_ms()
        while True:
            try:
                producer.produce(schemas.TOPIC_HOURLY, key=msg["station_id"], value=json.dumps(msg))
                break
            except BufferError:  # local queue full: let it drain
                producer.poll(0.1)
        producer.poll(0)
        sent += 1
        limiter.wait()

    def housekeeping() -> None:
        """Apply rate changes, write metrics and progress logs (called often, cheap)."""
        nonlocal last_log, last_metrics, sent_at_metrics, batch_id
        with state.lock:
            if state.rate_changed:
                limiter.set_rate(state.rate)
                state.rate_changed = False
        now = time.perf_counter()
        if now - last_log >= 5:
            log.info("sent %d (%.0f msg/s), event time %s%s", sent, sent / (now - t0), event_ts,
                     " [paused]" if state.paused else "")
            last_log = now
        if metrics is not None and now - last_metrics >= METRICS_EVERY_S:
            metrics(metrics_doc(run_id, batch_id, sent=sent, sent_interval=sent - sent_at_metrics,
                                interval_s=now - last_metrics, rate=state.rate, event_ts=event_ts,
                                paused=state.paused, injector=injector, replay_range=replay_range))
            batch_id += 1
            sent_at_metrics, last_metrics = sent, now

    try:
        i, was_paused = 0, False
        while i < len(plan):
            with state.lock:
                jump, state.jump_to = state.jump_to, None
            if jump is not None:
                i = next((k for k, h in enumerate(hour_list) if h >= jump), len(plan))
                log.info("jumped to hour index %d (%s)", i, iso(hour_list[i]) if i < len(plan) else "end")
                continue
            if state.paused:
                was_paused = True
                producer.poll(0.2)
                housekeeping()
                continue
            if was_paused:              # restart the token bucket, or it would burst to catch up
                limiter.set_rate(limiter.rate)
                was_paused = False
            hour, msgs = plan[i]
            event_ts = iso(hour)
            for n, msg in enumerate(msgs):
                for out in injector.offer(dict(msg), hour):
                    send(out)
                if n % 500 == 0:
                    housekeeping()
            housekeeping()
            i += 1
        for out in injector.drain():
            send(out)
    except KeyboardInterrupt:
        log.info("stopped by user")
    finally:
        stop.set()
        producer.flush(30)
        elapsed = time.perf_counter() - t0
        log.info("done: %d messages in %.1f s (%.0f msg/s); injected late=%d duplicate=%d",
                 sent, elapsed, sent / max(elapsed, 1e-9),
                 injector.counts["late"], injector.counts["duplicate"])
        if metrics is not None:
            metrics(metrics_doc(run_id, batch_id, sent=sent, sent_interval=sent - sent_at_metrics,
                                interval_s=time.perf_counter() - last_metrics, rate=state.rate,
                                event_ts=event_ts, paused=False, injector=injector))
        path = write_run_summary(run_id, args, injector, sent, t_start, datetime.now(timezone.utc))
        log.info("run summary: %s", path.relative_to(ROOT))


if __name__ == "__main__":
    main()
