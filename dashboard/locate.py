"""'My location' on the Alerts page: the user's position (browser GPS or a town) -> nearest station.

Pure functions (no Streamlit), tested in tests/test_locate.py.
"""
from __future__ import annotations

import math

import numpy as np
import pandas as pd

EARTH_KM = 6371.0
GRID_KM = 2.5                 # station spacing (T05)
OUTSIDE_KM = 10.0             # farther than this from every station = outside the station grid

# Town centres (approximate, ±1 km) for users without GPS, or when the browser does not allow it.
# (English, Arabic, lat, lon, governorate as in stations.gov_name_en). tests/test_locate.py checks that the
# nearest station of each town lies in that governorate, within 2.5 km.
TOWNS: list[tuple[str, str, float, float, str]] = [
    ("Jenin", "جنين", 32.4610, 35.2950, "Jenin"),
    ("Qabatiya", "قباطية", 32.4097, 35.2814, "Jenin"),
    ("Tubas", "طوباس", 32.3209, 35.3699, "Tubas"),
    ("Tammun", "طمون", 32.2820, 35.3850, "Tubas"),
    ("Tulkarm", "طولكرم", 32.3104, 35.0286, "Tulkarm"),
    ("Anabta", "عنبتا", 32.3080, 35.1170, "Tulkarm"),
    ("Qalqilya", "قلقيلية", 32.1897, 34.9706, "Qalqilya"),
    ("Nablus", "نابلس", 32.2211, 35.2544, "Nablus"),
    ("Salfit", "سلفيت", 32.0833, 35.1806, "Salfit"),
    ("Ramallah", "رام الله", 31.9038, 35.2034, "Ramallah"),
    ("Birzeit", "بيرزيت", 31.9720, 35.1950, "Ramallah"),
    ("Jericho", "أريحا", 31.8667, 35.4500, "Jericho"),
    ("Al-Auja", "العوجا", 31.9460, 35.4630, "Jericho"),
    ("Jerusalem", "القدس", 31.7780, 35.2354, "Jerusalem"),
    ("Bethlehem", "بيت لحم", 31.7054, 35.2024, "Bethlehem"),
    ("Beit Jala", "بيت جالا", 31.7150, 35.1870, "Bethlehem"),
    ("Hebron", "الخليل", 31.5326, 35.0998, "Hebron"),
    ("Halhul", "حلحول", 31.5800, 35.1000, "Hebron"),
    ("Dura", "دورا", 31.5069, 35.0283, "Hebron"),
    ("Yatta", "يطا", 31.4469, 35.0947, "Hebron"),
    ("Gaza City", "مدينة غزة", 31.5017, 34.4668, "Gaza"),
    ("Jabalia", "جباليا", 31.5272, 34.4831, "North Gaza"),
    ("Beit Lahia", "بيت لاهيا", 31.5500, 34.5000, "North Gaza"),
    ("Deir al-Balah", "دير البلح", 31.4170, 34.3500, "Deir Al-Balah"),
    ("Khan Younis", "خان يونس", 31.3462, 34.3063, "Khan Younis"),
    ("Rafah", "رفح", 31.2969, 34.2455, "Rafah"),
]


def town_label(t: tuple) -> str:
    return f"{t[0]} · {t[1]}"


def distance_km(lat: float, lon: float, lats, lons) -> np.ndarray:
    """Great-circle (haversine) distance from one point to many, in km."""
    p1, p2 = math.radians(lat), np.radians(np.asarray(lats, dtype=float))
    dphi = p2 - p1
    dl = np.radians(np.asarray(lons, dtype=float)) - math.radians(lon)
    a = np.sin(dphi / 2) ** 2 + math.cos(p1) * np.cos(p2) * np.sin(dl / 2) ** 2
    return 2 * EARTH_KM * np.arcsin(np.sqrt(a))


def nearest_station(stations: pd.DataFrame, lat: float, lon: float) -> tuple[pd.Series, float]:
    """The station closest to (lat, lon) and its distance in km."""
    d = distance_km(lat, lon, stations.lat, stations.lon)
    i = int(np.argmin(d))
    return stations.iloc[i], float(d[i])


def location_from_gps(value) -> tuple[dict | None, str | None]:
    """streamlit_js_eval get_geolocation() result -> ({lat, lon, accuracy_m}, None) or (None, error message).
    None while the browser has not answered yet."""
    if not value:
        return None, None
    if "error" in value:
        code = (value["error"] or {}).get("code")
        msg = {1: "location permission was refused in the browser",
               2: "the browser could not determine the position",
               3: "the browser took too long to find the position"}.get(code, value["error"].get("message", "error"))
        return None, msg
    c = value.get("coords") or {}
    if c.get("latitude") is None or c.get("longitude") is None:
        return None, "the browser returned no coordinates"
    return {"lat": float(c["latitude"]), "lon": float(c["longitude"]),
            "accuracy_m": float(c["accuracy"]) if c.get("accuracy") is not None else None}, None


def location_summary(label: str, station: pd.Series, km: float, latest: pd.DataFrame) -> dict:
    """What the 'My location' card says: nearest station, distance, governorate, its latest alert."""
    row = latest[latest.station_id == station.station_id] if not latest.empty else latest
    alert = None
    if not row.empty and isinstance(row.iloc[0].get("type"), str):
        r = row.iloc[0]
        alert = {"type": r["type"], "severity": r.get("severity"), "window_start": r.get("window_start")}
    return {"label": label, "station_id": station.station_id, "km": km, "gov": station.gov_name_en,
            "gov_ar": station.get("gov_name_ar"), "elev_m": station.get("elev_m"),
            "outside": km > OUTSIDE_KM, "alert": alert}
