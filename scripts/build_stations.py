"""Build the virtual station grid for Palestine (T05).

Stations are points on a regular 2.5 km grid (UTM 36N) that fall inside one of the
16 governorates of the OCHA COD-AB boundaries (admin level 2, v01 2023).

Input : data/raw/boundaries/pse_admin2.geojson  (download: --download)
Output: data/stations/stations.csv              (columns = contracts STATION_SCHEMA)

Run:
    python scripts/build_stations.py --download        # first time
    python scripts/build_stations.py                   # rebuild from cached inputs
"""
from __future__ import annotations

import argparse
import io
import json
import logging
import time
import zipfile
from pathlib import Path

import numpy as np
import pandas as pd
import requests
import shapely
from pyproj import Transformer
from shapely.geometry import Point, shape
from shapely.prepared import prep

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
BOUNDARIES = RAW / "boundaries" / "pse_admin2.geojson"
OUT = ROOT / "data" / "stations" / "stations.csv"
MAP_PNG = ROOT / "docs" / "stations_map.png"
COLUMNS = ["station_id", "lat", "lon", "elev_m", "cell_id", "cell_lat", "cell_lon", "cell_elev_m",
           "gov_code", "gov_name_en", "gov_name_ar", "region"]  # = contracts STATION_SCHEMA
ELEV_CACHE = RAW / "elevation_cache.json"
OPENTOPODATA = "https://api.opentopodata.org/v1/srtm90m"
CELL_CACHE = RAW / "power_cells.json"
POWER_HOURLY = "https://power.larc.nasa.gov/api/temporal/hourly/point"
# NASA POWER meteorology comes from MERRA-2: 0.5 deg latitude x 0.625 deg longitude cells.
CELL_DLAT, CELL_DLON = 0.5, 0.625

HDX_GEOJSON_ZIP = (
    "https://data.humdata.org/dataset/2caf8373-816f-458c-9913-71bddb9cab7c/resource/"
    "ca372385-4c79-4378-abf1-cb506fb98023/download/pse_admin_boundaries.geojson.zip"
)

# The COD-AB file has English names only; Arabic names are added here.
GOV_NAME_AR = {
    "PS0101": "جنين", "PS0105": "طوباس", "PS0110": "طولكرم", "PS0115": "نابلس",
    "PS0120": "قلقيلية", "PS0125": "سلفيت", "PS0130": "رام الله والبيرة", "PS0135": "أريحا",
    "PS0140": "القدس", "PS0145": "بيت لحم", "PS0150": "الخليل", "PS0255": "شمال غزة",
    "PS0260": "غزة", "PS0265": "دير البلح", "PS0270": "خانيونس", "PS0275": "رفح",
}

log = logging.getLogger("build_stations")


def download_boundaries() -> None:
    """Download the OCHA COD-AB GeoJSON zip from HDX and extract the admin-2 layer."""
    BOUNDARIES.parent.mkdir(parents=True, exist_ok=True)
    resp = requests.get(HDX_GEOJSON_ZIP, timeout=120)
    resp.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
        zf.extract(BOUNDARIES.name, BOUNDARIES.parent)
    log.info("saved %s", BOUNDARIES)


def load_governorates() -> list[dict]:
    """Return one dict per governorate with code, names, region and WGS84 polygon."""
    features = json.loads(BOUNDARIES.read_text())["features"]
    govs = []
    for f in features:
        p = f["properties"]
        govs.append({
            "gov_code": p["adm2_pcode"],
            "gov_name_en": p["adm2_name"],
            "gov_name_ar": GOV_NAME_AR[p["adm2_pcode"]],
            "region": "WB" if p["adm1_pcode"] == "PS01" else "GZ",
            "geom": shape(f["geometry"]),
        })
    return govs


def grid_points(govs: list[dict], spacing_m: float) -> pd.DataFrame:
    """Regular grid in UTM 36N; keep points that fall inside a governorate."""
    to_utm = Transformer.from_crs("EPSG:4326", "EPSG:32636", always_xy=True)
    to_wgs = Transformer.from_crs("EPSG:32636", "EPSG:4326", always_xy=True)
    def project(coords: np.ndarray) -> np.ndarray:
        return np.column_stack(to_utm.transform(coords[:, 0], coords[:, 1]))

    utm = [(g, shapely.transform(g["geom"], project)) for g in govs]
    minx = min(u.bounds[0] for _, u in utm)
    miny = min(u.bounds[1] for _, u in utm)
    maxx = max(u.bounds[2] for _, u in utm)
    maxy = max(u.bounds[3] for _, u in utm)
    xs = np.arange(minx + spacing_m / 2, maxx, spacing_m)
    ys = np.arange(maxy - spacing_m / 2, miny, -spacing_m)  # north -> south
    prepared = [(g, prep(u)) for g, u in utm]

    rows = []
    for y in ys:
        for x in xs:  # west -> east
            pt = Point(x, y)
            for g, pg in prepared:
                if pg.contains(pt):
                    lon, lat = to_wgs.transform(x, y)
                    rows.append({
                        "lat": round(lat, 5), "lon": round(lon, 5),
                        "gov_code": g["gov_code"], "gov_name_en": g["gov_name_en"],
                        "gov_name_ar": g["gov_name_ar"], "region": g["region"],
                    })
                    break
    df = pd.DataFrame(rows)
    df.insert(0, "station_id", [f"S{i:04d}" for i in range(1, len(df) + 1)])
    return df


def station_elevations(df: pd.DataFrame, batch: int = 100) -> list[float]:
    """SRTM 90 m elevation per station from OpenTopoData (100 points per call, 1 call/s).

    Results are cached in data/raw/elevation_cache.json so reruns make no API calls.
    """
    cache = json.loads(ELEV_CACHE.read_text()) if ELEV_CACHE.exists() else {}
    keys = [f"{lat:.5f},{lon:.5f}" for lat, lon in zip(df.lat, df.lon)]
    missing = [k for k in keys if k not in cache]
    for i in range(0, len(missing), batch):
        chunk = missing[i : i + batch]
        resp = requests.get(OPENTOPODATA, params={"locations": "|".join(chunk)}, timeout=60)
        resp.raise_for_status()
        for key, res in zip(chunk, resp.json()["results"]):
            cache[key] = res["elevation"]
        ELEV_CACHE.parent.mkdir(parents=True, exist_ok=True)
        ELEV_CACHE.write_text(json.dumps(cache))
        log.info("elevation %d/%d", min(i + batch, len(missing)), len(missing))
        time.sleep(1.1)
    return [float(cache[k]) if cache[k] is not None else float("nan") for k in keys]


def cell_of(lat: float, lon: float) -> tuple[str, float, float]:
    """Centre and id of the MERRA-2 / POWER cell that contains a point."""
    clat = round(lat / CELL_DLAT) * CELL_DLAT
    clon = round(lon / CELL_DLON) * CELL_DLON
    return f"c_{clat:.2f}_{clon:.3f}", clat, clon


def cell_elevations(cells: pd.DataFrame) -> dict[str, float]:
    """Cell elevation as reported by POWER (geometry.coordinates[2]); one tiny call per cell."""
    cache = json.loads(CELL_CACHE.read_text()) if CELL_CACHE.exists() else {}
    for row in cells.itertuples():
        if row.cell_id in cache:
            continue
        params = {"parameters": "T2M", "community": "AG", "latitude": row.cell_lat,
                  "longitude": row.cell_lon, "start": "20210101", "end": "20210101",
                  "format": "JSON", "time-standard": "UTC"}
        resp = requests.get(POWER_HOURLY, params=params, timeout=120)
        resp.raise_for_status()
        cache[row.cell_id] = float(resp.json()["geometry"]["coordinates"][2])
        CELL_CACHE.write_text(json.dumps(cache, indent=1))
        log.info("cell %s elevation %.1f m", row.cell_id, cache[row.cell_id])
        time.sleep(1)
    return cache


def plot_map(df: pd.DataFrame, govs: list[dict]) -> None:
    """Quick visual check: stations coloured by governorate, POWER cell centres as crosses."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(6, 9))
    for g in govs:
        polys = getattr(g["geom"], "geoms", [g["geom"]])
        for poly in polys:
            ax.plot(*poly.exterior.xy, color="grey", lw=0.6)
    codes = {c: i for i, c in enumerate(sorted(df.gov_code.unique()))}
    ax.scatter(df.lon, df.lat, s=3, c=df.gov_code.map(codes), cmap="tab20")
    cells = df.drop_duplicates("cell_id")
    ax.scatter(cells.cell_lon, cells.cell_lat, marker="x", s=80, c="black", label="POWER cell centre")
    ax.set_title(f"{len(df)} virtual stations (2.5 km grid), {len(cells)} NASA POWER cells")
    ax.set_xlabel("longitude")
    ax.set_ylabel("latitude")
    ax.set_aspect(1.18)
    ax.legend(loc="upper left")
    MAP_PNG.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(MAP_PNG, dpi=150, bbox_inches="tight")
    log.info("saved %s", MAP_PNG)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--download", action="store_true", help="download the boundaries from HDX first")
    ap.add_argument("--spacing-m", type=float, default=2500.0)
    ap.add_argument("--plot", action="store_true", help="also save docs/stations_map.png")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    if args.download or not BOUNDARIES.exists():
        download_boundaries()
    govs = load_governorates()
    df = grid_points(govs, args.spacing_m)
    log.info("%d stations in %d governorates", len(df), df.gov_code.nunique())
    df["elev_m"] = station_elevations(df)
    log.info("elevation range %.0f .. %.0f m, missing %d", df.elev_m.min(), df.elev_m.max(),
             df.elev_m.isna().sum())

    cells = [cell_of(lat, lon) for lat, lon in zip(df.lat, df.lon)]
    df["cell_id"] = [c[0] for c in cells]
    df["cell_lat"] = [c[1] for c in cells]
    df["cell_lon"] = [c[2] for c in cells]
    distinct = df[["cell_id", "cell_lat", "cell_lon"]].drop_duplicates()
    elev = cell_elevations(distinct)
    df["cell_elev_m"] = df.cell_id.map(elev)
    log.info("%d POWER cells", len(distinct))
    print(df.groupby("cell_id").agg(stations=("station_id", "size"),
                                    cell_elev_m=("cell_elev_m", "first")).to_string())

    assert df[COLUMNS].notna().all().all(), "stations.csv must not contain nulls"
    OUT.parent.mkdir(parents=True, exist_ok=True)
    df[COLUMNS].to_csv(OUT, index=False)
    log.info("saved %s (%d rows)", OUT, len(df))
    if args.plot:
        plot_map(df, govs)
    print(df.groupby(["region", "gov_name_en"]).size().to_string())


if __name__ == "__main__":
    main()
