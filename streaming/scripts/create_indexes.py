"""Creates every MongoDB index of docs/04_CONTRACTS.md section 4 for the collections this repo owns.
Idempotent: run it as often as you like.   python scripts/create_indexes.py
"""
import os

from pymongo import ASCENDING as ASC, DESCENDING as DESC, MongoClient

INDEXES = {
    "readings_hourly": [[("station_id", ASC), ("ts", DESC)], [("gov_code", ASC), ("ts", DESC)],
                        [("stream", ASC), ("ts", DESC)]],
    "window_aggregates": [[("metric", ASC), ("stream", ASC), ("window_start", DESC)],
                          [("station_id", ASC), ("window_start", DESC)]],
    "alerts": [[("stream", ASC), ("created_ts", DESC)], [("gov_code", ASC), ("window_start", DESC)], [("type", ASC)]],
    "station_state": [[("gov_code", ASC)]],
    "governorate_windows": [[("stream", ASC), ("window_start", DESC)]],
    "pipeline_metrics": [[("component", ASC), ("ts", DESC)]],
}



def main():
    uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    db = MongoClient(uri)[os.getenv("MONGO_DB", "mawsim")]
    for coll, specs in INDEXES.items():
        for spec in specs:
            name = db[coll].create_index(spec)
            print(f"{coll:22s} {name}")


if __name__ == "__main__":
    main()


