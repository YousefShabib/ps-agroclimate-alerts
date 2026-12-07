"""Dashboard data layer (T16): MongoDB reads + pure pandas shaping (testable without Mongo).

The dashboard only READS MongoDB (collections and fields from docs/CONTRACTS.md §4).
"""
from __future__ import annotations

import os

import pandas as pd

# Map colour classes. On a map every pair of colours can touch, so at most 3 hues + grey
# (dataviz rule: all-pairs palettes cap at 3 slots). Severity is shown by marker size, not hue.
ALERT_CLASS = {
    "frost": "frost", "severe_frost": "frost",
    "forecast_frost": "frost", "forecast_severe_frost": "frost",
    "heat": "heat", "forecast_heat": "heat",
    "heavy_rain": "water", "forecast_heavy_rain": "water",
    "dry_spell": "water", "sowing_window_open": "water",
}
CLASS_COLOR = {                      # RGB, validated categorical slots 1-3 + neutral grey
    "frost": (37, 125, 224),         # blue   #257de0
    "heat": (244, 114, 48),          # orange #f47230
    "water": (0, 184, 148),          # aqua   #00b894
    "none": (176, 176, 176),         # grey   #b0b0b0
}
CLASS_LABEL = {"frost": "Frost / severe frost", "heat": "Heat",
               "water": "Rain, dry spell, sowing", "none": "No alert"}
SEVERITY_RADIUS = {"severe": 6, "warning": 5, "info": 4, None: 3}   # pixels (grid is 2.5 km)


def mongo_db():
    from pymongo import MongoClient
    uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    return MongoClient(uri, serverSelectionTimeoutMS=3000)[os.getenv("MONGO_DB", "mawsim")]


# ------------------------------------------------------------------ reads ------------------
def read_stations(db) -> pd.DataFrame:
    cols = {"_id": 0, "station_id": 1, "lat": 1, "lon": 1, "elev_m": 1, "gov_code": 1,
            "gov_name_en": 1, "gov_name_ar": 1, "region": 1}
    return pd.DataFrame(list(db.stations.find({}, cols)))


def _alert_match(stream: str, gov_codes: list[str] | None) -> dict:
    """Alerts of one stream; the live view also shows forecast alerts."""
    q: dict = {"stream": {"$in": [stream, "forecast"] if stream == "live" else [stream]}}
    if gov_codes:
        q["gov_code"] = {"$in": gov_codes}
    return q


def read_alerts(db, stream: str, gov_codes: list[str] | None = None, limit: int = 50) -> pd.DataFrame:
    """Newest `limit` alerts (by created_ts) for the feed."""
    docs = db.alerts.find(_alert_match(stream, gov_codes), {"_id": 0}).sort("created_ts", -1).limit(limit)
    return pd.DataFrame(list(docs))


def read_latest_per_station(db, stream: str, gov_codes: list[str] | None = None) -> pd.DataFrame:
    """One row per station with its newest alert (by window_start), computed in MongoDB."""
    pipe = [{"$match": _alert_match(stream, gov_codes)},
            {"$sort": {"window_start": -1, "created_ts": -1}},
            {"$group": {"_id": "$station_id", "type": {"$first": "$type"},
                        "severity": {"$first": "$severity"}, "window_start": {"$first": "$window_start"}}},
            {"$project": {"_id": 0, "station_id": "$_id", "type": 1, "severity": 1, "window_start": 1}}]
    return pd.DataFrame(list(db.alerts.aggregate(pipe, allowDiskUse=True)),
                        columns=["station_id", "type", "severity", "window_start"])


def read_alert_stats(db, stream: str, gov_codes: list[str] | None = None) -> dict:
    """Exact totals for the headline: alerts, distinct stations, newest window, per governorate."""
    m = _alert_match(stream, gov_codes)
    total = db.alerts.count_documents(m)
    if not total:
        return {"total": 0, "stations": 0, "latest_window": None,
                "by_gov": pd.DataFrame(columns=["gov_code", "stations"])}
    pipe = [{"$match": m}, {"$group": {"_id": {"g": "$gov_code", "s": "$station_id"},
                                       "w": {"$max": "$window_start"}}},
            {"$group": {"_id": "$_id.g", "stations": {"$sum": 1}, "w": {"$max": "$w"}}}]
    g = pd.DataFrame(list(db.alerts.aggregate(pipe, allowDiskUse=True))).rename(columns={"_id": "gov_code"})
    return {"total": total, "stations": int(g.stations.sum()), "latest_window": g.w.max(),
            "by_gov": g[["gov_code", "stations"]].sort_values("stations", ascending=False)}


def read_frost_windows(db, stream: str, station_id: str) -> pd.DataFrame:
    q = {"metric": "frost12h", "stream": stream, "station_id": station_id}
    cols = {"_id": 0, "window_start": 1, "window_end": 1, "hours_below_0": 1, "hours_below_m2": 1,
            "t2m_min": 1, "n_readings": 1}
    return pd.DataFrame(list(db.window_aggregates.find(q, cols).sort("window_start", 1)))


def stations_with_frost(db, stream: str, limit: int = 200) -> list[str]:
    """Stations that have frost windows, most frost-hours first (for the station picker)."""
    pipe = [{"$match": {"metric": "frost12h", "stream": stream, "hours_below_0": {"$gt": 0}}},
            {"$group": {"_id": "$station_id", "h": {"$max": "$hours_below_0"}}},
            {"$sort": {"h": -1, "_id": 1}}, {"$limit": limit}]
    return [d["_id"] for d in db.window_aggregates.aggregate(pipe)]


# ------------------------------------------------------------------ shaping ----------------
def map_points(stations: pd.DataFrame, latest: pd.DataFrame) -> pd.DataFrame:
    """Stations with colour, radius and a tooltip label from their latest alert (read_latest_per_station)."""
    p = stations.merge(latest, on="station_id", how="left")
    p["cls"] = p["type"].map(ALERT_CLASS).fillna("none")
    p["color"] = p["cls"].map(CLASS_COLOR)
    p["radius"] = p["severity"].map(lambda s: SEVERITY_RADIUS.get(s if isinstance(s, str) else None, 3))
    p["alert"] = p["type"].fillna("none")
    p["when"] = p["window_start"].map(lambda t: "" if pd.isna(t) else pd.Timestamp(t).strftime("%Y-%m-%d %H:%M UTC"))
    p["color"] = p["color"].map(list)
    # only JSON-safe columns go to the browser (NaN / Timestamp break deck.gl's data)
    return p[["station_id", "lat", "lon", "elev_m", "gov_name_en", "cls", "color", "radius", "alert", "when"]]


def name_governorates(by_gov: pd.DataFrame, stations: pd.DataFrame) -> pd.DataFrame:
    """Add English and Arabic governorate names to a gov_code table."""
    names = stations.drop_duplicates("gov_code")[["gov_code", "gov_name_en", "gov_name_ar"]]
    return by_gov.merge(names, on="gov_code", how="left")


def feed_table(alerts: pd.DataFrame, stations: pd.DataFrame, n: int = 50) -> pd.DataFrame:
    """The alerts feed: newest n alerts with governorate names, readable columns."""
    cols = ["created_ts", "type", "severity", "station_id", "gov_name_en", "window_start",
            "window_end", "value", "unit", "threshold", "lead_h"]
    if alerts.empty:
        return pd.DataFrame(columns=cols)
    a = alerts.sort_values("created_ts", ascending=False).head(n)
    a = a.merge(stations[["station_id", "gov_name_en"]], on="station_id", how="left")
    return a[[c for c in cols if c in a.columns]]
