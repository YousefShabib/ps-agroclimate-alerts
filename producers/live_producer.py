"""Live producer (T14): Open-Meteo current conditions -> Kafka `weather.now`, every 15 min.

One request per poll covers all NASA POWER cells (elevation = cell elevation, so values match
POWER's height). Each cell's values are fanned out to the stations of that cell:
source="open-meteo-now", interval_h=0.25, ts = current.time (UTC, end of the 15-min interval),
ws2m = wind_speed_10m x 0.748 (FAO-56). Polling the same current.time twice gives the same
event_id: a real duplicate, which Q1's Bloom filter must drop.

Run:
    python producers/live_producer.py              # every 15 min until Ctrl+C
    python producers/live_producer.py --once       # one poll (test)
"""
from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from producers.common import (  # noqa: E402
    ROOT, load_contracts, make_producer, metrics_sink, now_iso_ms, poll_forever, publish,
)
from producers.open_meteo import VARS, base_params, fetch, load_cells, now_messages  # noqa: E402

log = logging.getLogger("live_producer")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--every-min", type=float, default=15, help="poll interval in minutes (default 15)")
    ap.add_argument("--once", action="store_true", help="poll once and exit")
    ap.add_argument("--stations-csv", type=Path, default=ROOT / "data" / "stations" / "stations.csv")
    ap.add_argument("--bootstrap", default=None, help="Kafka bootstrap (default $KAFKA_BOOTSTRAP)")
    ap.add_argument("--no-metrics", action="store_true", help="do not write pipeline_metrics")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    schemas, _ = load_contracts()
    cells, by_cell = load_cells(args.stations_csv)
    params = {**base_params(cells), "current": VARS}
    producer = make_producer(args.bootstrap)
    metrics = None if args.no_metrics else metrics_sink()
    run_id = "live-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    n_poll = 0

    def poll() -> None:
        nonlocal n_poll
        resp = fetch(params)
        msgs = now_messages(resp, cells, by_cell, now_iso_ms(), schemas.SCHEMA_VERSION)
        n = publish(producer, schemas.TOPIC_NOW, msgs)
        ts = msgs[0]["ts"] if msgs else None
        log.info("poll %d: %d cells -> %d messages to %s, ts %s", n_poll, len(resp), n,
                 schemas.TOPIC_NOW, ts)
        if metrics:
            metrics({"_id": f"live_producer|{run_id}|{n_poll}", "component": "live_producer",
                     "run_id": run_id, "batch_id": n_poll, "ts": datetime.now(timezone.utc),
                     "num_input_rows": n, "event_ts": ts, "cells": len(resp)})
        n_poll += 1

    log.info("%d cells, %d stations; polling every %g min", len(cells), sum(map(len, by_cell.values())),
             args.every_min)
    poll_forever(poll, args.every_min * 60, once=args.once)


if __name__ == "__main__":
    main()
