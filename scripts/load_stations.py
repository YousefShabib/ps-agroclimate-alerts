"""Load data/stations/stations.csv into the MongoDB collection `stations` (T05).

Each document: _id = station_id, all stations.csv columns, plus `loc` (GeoJSON Point [lon, lat]).
Indexes: `loc` 2dsphere and `gov_code`. Safe to run many times (replace upserts).

Run:
    python scripts/load_stations.py            # uses MONGO_URI / MONGO_DB from the environment
"""
from __future__ import annotations

import argparse
import logging
import os
from pathlib import Path

import pandas as pd
from pymongo import ASCENDING, GEOSPHERE, MongoClient, ReplaceOne

ROOT = Path(__file__).resolve().parents[1]
STATIONS = ROOT / "data" / "stations" / "stations.csv"

log = logging.getLogger("load_stations")


def to_documents(df: pd.DataFrame) -> list[dict]:
    docs = []
    for rec in df.to_dict("records"):
        rec["_id"] = rec["station_id"]
        rec["loc"] = {"type": "Point", "coordinates": [rec["lon"], rec["lat"]]}
        docs.append(rec)
    return docs


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://localhost:27017"))
    ap.add_argument("--db", default=os.getenv("MONGO_DB", "mawsim"))
    ap.add_argument("--csv", type=Path, default=STATIONS)
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    df = pd.read_csv(args.csv, dtype={"station_id": str, "gov_code": str})
    coll = MongoClient(args.mongo_uri)[args.db]["stations"]
    result = coll.bulk_write([ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in to_documents(df)])
    coll.create_index([("loc", GEOSPHERE)])
    coll.create_index([("gov_code", ASCENDING)])
    log.info("stations: %d upserted, %d modified, %d total in %s.stations",
             result.upserted_count, result.modified_count, coll.count_documents({}), args.db)


if __name__ == "__main__":
    main()
