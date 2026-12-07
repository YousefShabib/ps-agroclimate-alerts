"""Forecast producer (T14): Open-Meteo hourly forecast for the next 48 h -> Kafka `weather.forecast`.

Every 60 min, one request for all NASA POWER cells (elevation = cell elevation).
issued_ts = poll time floored to the hour; lead_h = hours from issued_ts to the valid time ts;
event_id = station_id|issued_ts|ts. ws2m = wind_speed_10m x 0.748 (FAO-56).
Q5 (Ansam) turns these into forecast_* alerts.

Run:
    python producers/forecast_producer.py              # every 60 min until Ctrl+C
    python producers/forecast_producer.py --once       # one poll (test)
"""
from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from producers.common import (  # noqa: E402
    ROOT, iso, load_contracts, make_producer, metrics_sink, now_iso_ms, poll_forever, publish,
)
from producers.open_meteo import (  # noqa: E402
    VARS, base_params, fetch, forecast_messages, issued_hour, load_cells,
)

log = logging.getLogger("forecast_producer")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--every-min", type=float, default=60, help="poll interval in minutes (default 60)")
    ap.add_argument("--hours", type=int, default=48, help="forecast horizon in hours (default 48)")
    ap.add_argument("--once", action="store_true", help="poll once and exit")
    ap.add_argument("--stations-csv", type=Path, default=ROOT / "data" / "stations" / "stations.csv")
    ap.add_argument("--bootstrap", default=None, help="Kafka bootstrap (default $KAFKA_BOOTSTRAP)")
    ap.add_argument("--no-metrics", action="store_true", help="do not write pipeline_metrics")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    schemas, _ = load_contracts()
    cells, by_cell = load_cells(args.stations_csv)
    params = {**base_params(cells), "hourly": VARS, "forecast_hours": args.hours}
    producer = make_producer(args.bootstrap)
    metrics = None if args.no_metrics else metrics_sink()
    run_id = "forecast-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    n_poll = 0

    def poll() -> None:
        nonlocal n_poll
        issued = issued_hour(datetime.now(timezone.utc))
        resp = fetch(params)
        msgs = forecast_messages(resp, cells, by_cell, issued, now_iso_ms(), schemas.SCHEMA_VERSION)
        n = publish(producer, schemas.TOPIC_FORECAST, msgs)
        leads = sorted({m["lead_h"] for m in msgs})
        log.info("poll %d: issued %s, %d cells -> %d messages to %s, lead_h %s..%s", n_poll,
                 iso(issued), len(resp), n, schemas.TOPIC_FORECAST,
                 leads[0] if leads else "-", leads[-1] if leads else "-")
        if metrics:
            metrics({"_id": f"forecast_producer|{run_id}|{n_poll}", "component": "forecast_producer",
                     "run_id": run_id, "batch_id": n_poll, "ts": datetime.now(timezone.utc),
                     "num_input_rows": n, "issued_ts": iso(issued), "cells": len(resp)})
        n_poll += 1

    log.info("%d cells, %d stations; %d h forecast every %g min", len(cells),
             sum(map(len, by_cell.values())), args.hours, args.every_min)
    poll_forever(poll, args.every_min * 60, once=args.once)


if __name__ == "__main__":
    main()
