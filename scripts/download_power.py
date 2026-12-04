"""Download NASA POWER hourly weather for every POWER cell in stations.csv (T06).

Parameters: T2M (deg C), RH2M (%), WS2M (m/s), PRECTOTCORR (mm/h), community AG, UTC.
POWER hourly values are averages over one hour; the key YYYYMMDDHH is the START of that hour.
We store `ts` = END of the hour (key + 1 h), so every value describes the interval ending at ts,
which is the convention of the Kafka messages (see docs/CONTRACTS.md).

Output: data/power/hourly/year=YYYY/<cell_id>.parquet   (columns = POWER_HOURLY_COLUMNS)
        -999 fill values become null; hours not yet published at the end are dropped.

Run:
    python scripts/download_power.py --start 2021-11-01 --end 2022-03-31     # one frost season
    python scripts/download_power.py --years 2001-2026                        # full history
    python scripts/download_power.py --sample                                 # write the committed sample
Files that already exist are skipped, so an interrupted run can simply be restarted.
"""
from __future__ import annotations

import argparse
import logging
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[1]
STATIONS = ROOT / "data" / "stations" / "stations.csv"
OUT_DIR = ROOT / "data" / "power" / "hourly"
SAMPLE = ROOT / "data" / "sample" / "power_hourly_sample.parquet"
API = "https://power.larc.nasa.gov/api/temporal/hourly/point"
PARAMS = {"T2M": "t2m", "RH2M": "rh2m", "WS2M": "ws2m", "PRECTOTCORR": "precip"}
COLUMNS = ["cell_id", "cell_lat", "cell_lon", "cell_elev_m", "ts", "t2m", "rh2m", "ws2m", "precip"]
FILL = -999.0
FIRST_DAY = date(2001, 1, 1)  # first day of POWER hourly data

log = logging.getLogger("download_power")


def fetch(cell_lat: float, cell_lon: float, start: date, end: date, retries: int = 5) -> dict:
    """One POWER request with retry and exponential back-off."""
    params = {"parameters": ",".join(PARAMS), "community": "AG", "latitude": cell_lat,
              "longitude": cell_lon, "start": start.strftime("%Y%m%d"),
              "end": end.strftime("%Y%m%d"), "format": "JSON", "time-standard": "UTC"}
    for attempt in range(retries):
        try:
            resp = requests.get(API, params=params, timeout=300)
            if resp.status_code == 200:
                return resp.json()
            log.warning("HTTP %s: %s", resp.status_code, resp.text[:200])
        except requests.RequestException as exc:
            log.warning("request failed: %s", exc)
        time.sleep(5 * 2**attempt)
    raise RuntimeError(f"POWER request failed for {cell_lat},{cell_lon} {start}..{end}")


def to_frame(payload: dict, cell: pd.Series) -> pd.DataFrame:
    """POWER JSON -> tidy hourly frame with nulls for fill values and ts = end of hour."""
    par = payload["properties"]["parameter"]
    df = pd.DataFrame({PARAMS[k]: pd.Series(par[k]) for k in PARAMS})
    df = df.replace(FILL, float("nan"))
    start_of_hour = pd.to_datetime(df.index, format="%Y%m%d%H", utc=True)
    df["ts"] = start_of_hour + pd.Timedelta(hours=1)
    # trailing hours that are not published yet come back as fill values in every column
    published = df[list(PARAMS.values())].notna().any(axis=1)
    if not published.all():
        last = published[published].index.max() if published.any() else None
        df = df.loc[:last] if last is not None else df.iloc[0:0]
    for col in ("cell_id", "cell_lat", "cell_lon", "cell_elev_m"):
        df[col] = cell[col]
    return df.reset_index(drop=True)[COLUMNS]


def year_chunks(start: date, end: date):
    """Split [start, end] into calendar-year pieces: one request per cell and year."""
    y = start.year
    while y <= end.year:
        s, e = max(start, date(y, 1, 1)), min(end, date(y, 12, 31))
        yield y, s, e
        y += 1


def download(start: date, end: date, force: bool = False) -> None:
    cells = (pd.read_csv(STATIONS)[["cell_id", "cell_lat", "cell_lon", "cell_elev_m"]]
             .drop_duplicates("cell_id").reset_index(drop=True))
    log.info("%d cells, %s .. %s", len(cells), start, end)
    for _, cell in cells.iterrows():
        for year, s, e in year_chunks(start, end):
            out = OUT_DIR / f"year={year}" / f"{cell.cell_id}.parquet"
            partial = s != date(year, 1, 1) or e != date(year, 12, 31)
            if out.exists() and not force:
                old = pd.read_parquet(out, columns=["ts"])
                if old.ts.min() <= pd.Timestamp(s, tz="UTC") + pd.Timedelta(hours=1) and \
                        old.ts.max() >= pd.Timestamp(e, tz="UTC") + pd.Timedelta(hours=23):
                    continue  # already covers the requested range
            t0 = time.perf_counter()
            df = to_frame(fetch(cell.cell_lat, cell.cell_lon, s, e), cell)
            if out.exists() and not force:  # merge with what we already have
                df = (pd.concat([pd.read_parquet(out), df]).drop_duplicates("ts", keep="last")
                      .sort_values("ts").reset_index(drop=True))
            out.parent.mkdir(parents=True, exist_ok=True)
            df.to_parquet(out, index=False)
            log.info("%s %d: %d rows%s (%.1f s)", cell.cell_id, year, len(df),
                     " partial" if partial else "", time.perf_counter() - t0)
            time.sleep(1)


def write_sample(start: date, end: date) -> None:
    """Combine all cells for [start, end] into the small committed sample file."""
    files = sorted(OUT_DIR.glob("year=*/*.parquet"))
    df = pd.concat(pd.read_parquet(f) for f in files)
    lo, hi = pd.Timestamp(start, tz="UTC"), pd.Timestamp(end, tz="UTC") + pd.Timedelta(days=1)
    df = df[(df.ts > lo) & (df.ts <= hi)].sort_values(["ts", "cell_id"]).reset_index(drop=True)
    SAMPLE.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(SAMPLE, index=False)
    log.info("sample %s: %d rows, %.1f MB", SAMPLE.name, len(df), SAMPLE.stat().st_size / 1e6)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--start", type=date.fromisoformat, help="first day, e.g. 2021-11-01")
    ap.add_argument("--end", type=date.fromisoformat, help="last day, e.g. 2022-03-31")
    ap.add_argument("--years", help="e.g. 2001-2026 (end is capped at yesterday)")
    ap.add_argument("--sample", action="store_true", help="write data/sample from Nov 2021-Mar 2022")
    ap.add_argument("--force", action="store_true", help="re-download existing files")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
    if args.sample:
        download(date(2021, 11, 1), date(2022, 3, 31), args.force)
        write_sample(date(2021, 11, 1), date(2022, 3, 31))
        return
    if args.years:
        y0, y1 = (int(y) for y in args.years.split("-"))
        start, end = max(date(y0, 1, 1), FIRST_DAY), min(date(y1, 12, 31), yesterday)
    elif args.start and args.end:
        start, end = args.start, min(args.end, yesterday)
    else:
        ap.error("give --start/--end, --years or --sample")
    download(start, end, args.force)


if __name__ == "__main__":
    main()
