"""Q5 pure logic: alerts from forecast hours (plain Python, no Spark).
Input rows: dicts with station_id, gov_code, issued_ts, ts (naive-UTC datetimes), t2m_corr, precip."""
from collections import defaultdict
from datetime import timedelta

from .state import iso_z, local_day, local_day_start_utc

HOUR = timedelta(hours=1)


def _lead(issued, start) -> int:
    return max(0, int((start - issued).total_seconds() // 3600))


def _mk(atype, severity, station, gov, start, end, value, thr, unit, lead, created):
    return {"schema_version": 1, "alert_id": f"{atype}|forecast|{station}|{iso_z(start)}",
            "type": atype, "severity": severity, "station_id": station, "gov_code": gov, "stream": "forecast",
            "window_start": iso_z(start), "window_end": iso_z(end), "value": float(value),
            "threshold": float(thr), "unit": unit, "lead_h": lead, "source_query": "Q5",
            "created_ts": iso_z(created)}


def forecast_alerts(rows, th: dict, created):
    """One alert per type per station (the first triggering span of the NEWEST issued_ts)."""
    a = th["alerts"]
    off = th["local_day"]["utc_offset_hours"]
    by_station = defaultdict(list)
    for r in rows:
        by_station[r["station_id"]].append(r)
    out = []
    for sid, rs in by_station.items():
        newest = max(r["issued_ts"] for r in rs)
        rs = sorted((r for r in rs if r["issued_ts"] == newest), key=lambda r: r["ts"])
        gov, issued = rs[0]["gov_code"], newest
        f = a["frost"]; span = timedelta(hours=12)
        for r in rs:
            win = [x for x in rs if r["ts"] <= x["ts"] < r["ts"] + span]
            cold = [x for x in win if x["t2m_corr"] is not None and x["t2m_corr"] < f["temp_below_c"]]
            if len(cold) >= f["min_hours"]:
                start = cold[0]["ts"]
                out.append(_mk("forecast_frost", "warning", sid, gov, start, start + span, len(cold),
                               f["min_hours"], "h", _lead(issued, start), created))
                break
        s = a["severe_frost"]
        for r in rs:
            if r["t2m_corr"] is not None and r["t2m_corr"] < s["temp_below_c"]:
                out.append(_mk("forecast_severe_frost", "severe", sid, gov, r["ts"], r["ts"] + HOUR,
                               r["t2m_corr"], s["temp_below_c"], "degC", _lead(issued, r["ts"]), created))
                break
        h = a["heat"]; days = defaultdict(list)
        for r in rs:
            if r["t2m_corr"] is not None and r["t2m_corr"] > h["temp_above_c"]:
                days[local_day(r["ts"], off)].append(r)
        for d in sorted(days):
            if len(days[d]) >= h["min_hours"]:
                start = local_day_start_utc(d, off)
                out.append(_mk("forecast_heat", "warning", sid, gov, start, start + timedelta(days=1),
                               len(days[d]), h["min_hours"], "h", _lead(issued, days[d][0]["ts"]), created))
                break
        rr = a["heavy_rain"]; span = timedelta(hours=24)
        for r in rs:
            win = [x for x in rs if r["ts"] <= x["ts"] < r["ts"] + span]
            total = sum((x["precip"] or 0.0) for x in win)
            if total >= rr["min_mm"]:
                wet = [x for x in win if (x["precip"] or 0.0) > 0]
                start = wet[0]["ts"] if wet else r["ts"]
                out.append(_mk("forecast_heavy_rain", "warning", sid, gov, start, start + span, total,
                               rr["min_mm"], "mm", _lead(issued, start), created))
                break
    return out

