"""Open-Meteo helpers for the live and forecast producers (T14).

One HTTP request per poll covers every NASA POWER cell (comma-separated coordinates).
`elevation` = the POWER cell elevation, so Open-Meteo values refer to the same height as the POWER
values, and Q1 applies the same lapse-rate correction to both streams.
Wind: Open-Meteo gives wind at 10 m; ws2m = ws10 x 0.748 (FAO-56 eq. 47 log wind profile,
u2 = uz * 4.87 / ln(67.8 z - 5.42) with z = 10 m).
Terms: free API for non-commercial use, < 10,000 calls/day (we make ~120/day). See SOURCES.md.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

from producers.common import iso

URL = "https://api.open-meteo.com/v1/forecast"
VARS = "temperature_2m,relative_humidity_2m,wind_speed_10m,precipitation"
WS10_TO_WS2 = 0.748   # FAO-56 eq. 47 for z = 10 m: 4.87 / ln(67.8*10 - 5.42) = 0.7479

log = logging.getLogger("open_meteo")


def load_cells(stations_csv: Path) -> tuple[pd.DataFrame, dict[str, list[str]]]:
    """Distinct POWER cells (cell_id, cell_lat, cell_lon, cell_elev_m) and cell_id -> station ids."""
    st = pd.read_csv(stations_csv, dtype={"station_id": str})
    cells = (st.groupby("cell_id", sort=True)
               .agg(cell_lat=("cell_lat", "first"), cell_lon=("cell_lon", "first"),
                    cell_elev_m=("cell_elev_m", "first"))
               .reset_index())
    by_cell = st.groupby("cell_id").station_id.apply(list).to_dict()
    return cells, by_cell


def base_params(cells: pd.DataFrame) -> dict:
    return {"latitude": ",".join(f"{v:g}" for v in cells.cell_lat),
            "longitude": ",".join(f"{v:g}" for v in cells.cell_lon),
            "elevation": ",".join(f"{v:g}" for v in cells.cell_elev_m),
            "wind_speed_unit": "ms", "timezone": "GMT"}


def fetch(params: dict, attempts: int = 3, timeout: float = 20) -> list[dict]:
    """GET with retry and back-off. Returns one JSON object per location, in input order."""
    for a in range(1, attempts + 1):
        try:
            r = requests.get(URL, params=params, timeout=timeout)
            r.raise_for_status()
            j = r.json()
            return j if isinstance(j, list) else [j]
        except (requests.RequestException, ValueError) as e:
            if a == attempts:
                raise
            wait = 5 * 2 ** (a - 1)
            log.warning("Open-Meteo request failed (%s), retry %d in %d s", e, a, wait)
            time.sleep(wait)
    return []


def _num(v, nd: int = 2):
    return None if v is None else round(float(v), nd)


def _ts(t: str) -> str:
    """Open-Meteo GMT time '2026-12-07T14:15' -> contract ISO '2026-12-07T14:15:00Z'."""
    return t + ":00Z" if len(t) == 16 else t.rstrip("Z") + "Z"


def now_messages(resp: list[dict], cells: pd.DataFrame, by_cell: dict[str, list[str]],
                 ingest_ts: str, schema_version: int = 1) -> list[dict]:
    """Reading v1 messages for weather.now: one per station, fanned out from its cell."""
    out = []
    for cell_id, loc in zip(cells.cell_id, resp):
        cur = loc["current"]
        ts = _ts(cur["time"])
        values = {"t2m": _num(cur.get("temperature_2m")), "rh2m": _num(cur.get("relative_humidity_2m")),
                  "ws2m": None if cur.get("wind_speed_10m") is None
                  else round(cur["wind_speed_10m"] * WS10_TO_WS2, 2),
                  "precip": _num(cur.get("precipitation"))}
        interval_h = round(cur.get("interval", 900) / 3600, 4)
        for sid in by_cell.get(cell_id, []):
            out.append({"schema_version": schema_version, "event_id": f"{sid}|{ts}", "station_id": sid,
                        "ts": ts, "interval_h": interval_h, **values, "source": "open-meteo-now",
                        "ingest_ts": ingest_ts, "inject": None})
    return out


def issued_hour(now: datetime) -> datetime:
    """Poll time floored to the hour (UTC)."""
    return now.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)


def forecast_messages(resp: list[dict], cells: pd.DataFrame, by_cell: dict[str, list[str]],
                      issued: datetime, ingest_ts: str, schema_version: int = 1) -> list[dict]:
    """Forecast v1 messages for weather.forecast: station x valid hour, lead_h >= 0."""
    issued_s = iso(issued)
    out = []
    for cell_id, loc in zip(cells.cell_id, resp):
        h = loc["hourly"]
        for i, t in enumerate(h["time"]):
            ts = _ts(t)
            valid = datetime.fromisoformat(ts.replace("Z", "+00:00"))
            lead_h = int((valid - issued) / timedelta(hours=1))
            if lead_h < 0:
                continue
            ws10 = h["wind_speed_10m"][i]
            values = {"t2m": _num(h["temperature_2m"][i]), "rh2m": _num(h["relative_humidity_2m"][i]),
                      "ws2m": None if ws10 is None else round(ws10 * WS10_TO_WS2, 2),
                      "precip": _num(h["precipitation"][i])}
            for sid in by_cell.get(cell_id, []):
                out.append({"schema_version": schema_version,
                            "event_id": f"{sid}|{issued_s}|{ts}", "station_id": sid,
                            "issued_ts": issued_s, "ts": ts, "lead_h": lead_h, **values,
                            "source": "open-meteo-forecast", "ingest_ts": ingest_ts})
    return out
