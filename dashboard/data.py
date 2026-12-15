"""Dashboard data layer (T16): MongoDB reads + pure pandas shaping (testable without Mongo).

The dashboard only READS MongoDB (collections and fields from docs/CONTRACTS.md §4).
"""
from __future__ import annotations

import json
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


# ------------------------------------------------------------------ pipeline health (T24) --
# Colour follows the component's role, never its rank, so a filter never repaints a line.
# Categorical slots 1-7 in fixed order (dataviz reference palette, light mode).
ROLE_COLOR = {"producer": "#257de0", "Q1": "#f47230", "Q2": "#00b894", "Q3": "#f2a600",
              "Q4": "#ee7fac", "Q5": "#008a17", "forecast_producer": "#6a4ce2"}
STREAM_PRODUCERS = {"replay": ["replay_producer"], "live": ["live_producer", "forecast_producer"]}
STREAM_QUERY_SUFFIX = {"replay": "replay", "live": "(live|forecast)"}
# a component is "running" while it reports at least this often (3x its normal interval)
STALE_AFTER_S = {"replay_producer": 60, "live_producer": 20 * 60, "forecast_producer": 75 * 60}
QUERY_STALE_AFTER_S = 120
METRIC_NUMBERS = ["num_input_rows", "input_rows_per_sec", "processed_rows_per_sec", "batch_duration_ms",
                  "num_rows_dropped_by_watermark", "state_rows", "kafka_lag", "target_rate"]


ROLE_COLOR_DARK = {"producer": "#338ced", "Q1": "#e76624", "Q2": "#00a888", "Q3": "#d28e05",
                   "Q4": "#e24d8b", "Q5": "#0aac23", "forecast_producer": "#9887ef"}


def component_role(component: str) -> str:
    if component == "forecast_producer":
        return "forecast_producer"
    if component.endswith("_producer"):
        return "producer"
    return component.split("-", 1)[0]          # "Q2-replay" -> "Q2"


def component_color(component: str, dark: bool = False) -> str:
    return (ROLE_COLOR_DARK if dark else ROLE_COLOR).get(component_role(component), "#b0b0b0")


def is_query(component: str) -> bool:
    return not component.endswith("_producer")


def component_dashes(components) -> dict:
    """Line dash per component: one job can run several queries (Q2-frost12h-replay, Q2-heat1d-replay,
    ...); they share the job's colour, so the 2nd and 3rd of a job get a dashed / dotted line."""
    styles, seen, out = ["solid", "dash", "dot", "dashdot"], {}, {}
    for c in components:
        r = component_role(c)
        out[c] = styles[seen.get(r, 0) % len(styles)]
        seen[r] = seen.get(r, 0) + 1
    return out


def _metrics_match(stream: str, since=None) -> dict:
    # Ansam's query names: Q1-replay, Q2-frost12h-replay, Q4-hll-replay, Q5-forecast (one per query);
    # Q1's extra counters (Q1-replay-counters) are not matched.
    q: dict = {"$or": [{"component": {"$in": STREAM_PRODUCERS[stream]}},
                       {"component": {"$regex": f"^Q\\d+(-[A-Za-z0-9]+)*-{STREAM_QUERY_SUFFIX[stream]}$"}}]}
    if since is not None:
        q["ts"] = {"$gte": since}
    return q


def read_metrics(db, stream: str, since=None, limit: int = 20000) -> pd.DataFrame:
    """pipeline_metrics rows of one stream (producers + Spark queries), oldest first."""
    cols = {"_id": 0, "component": 1, "run_id": 1, "batch_id": 1, "ts": 1, "num_input_rows": 1,
            "input_rows_per_sec": 1, "processed_rows_per_sec": 1, "batch_duration_ms": 1,
            "num_rows_dropped_by_watermark": 1, "state_rows": 1, "watermark": 1, "kafka_lag": 1,
            "target_rate": 1, "event_ts": 1, "paused": 1, "sent": 1, "replay_start": 1, "replay_end": 1}
    docs = list(db.pipeline_metrics.find(_metrics_match(stream, since), cols).sort("ts", -1).limit(limit))
    df = pd.DataFrame(docs)
    if df.empty:
        return df
    df["ts"] = pd.to_datetime(df["ts"], utc=True)
    for c in METRIC_NUMBERS:                    # producers have no batch fields, queries no target
        df[c] = pd.to_numeric(df[c], errors="coerce") if c in df else float("nan")
    return df.sort_values("ts").reset_index(drop=True)


def rows_per_sec(m: pd.DataFrame) -> pd.Series:
    """Arrival rate: producers' messages sent per second, queries' Kafka rows read per second
    (Spark inputRowsPerSecond). processedRowsPerSecond is per-batch speed, not arrival, so it is not
    compared with the producer."""
    return m["input_rows_per_sec"].astype(float)


def _truthy(v) -> bool:
    return v is not None and not (isinstance(v, float) and pd.isna(v)) and bool(v)


def component_status(m: pd.DataFrame, now) -> pd.DataFrame:
    """One row per component: last report, its age, running / paused / idle, last rate."""
    rows = []
    rate = rows_per_sec(m)
    for comp, g in m.groupby("component", sort=False):
        last = g.iloc[-1]
        age = (pd.Timestamp(now) - last.ts).total_seconds()
        limit = STALE_AFTER_S.get(comp, QUERY_STALE_AFTER_S)
        if age > limit:
            status = "idle"
        elif _truthy(last.get("paused")):
            status = "paused"
        else:
            status = "running"
        rows.append({"component": comp, "role": component_role(comp), "last_ts": last.ts,
                     "age_s": age, "status": status, "rate": float(rate[g.index[-1]])})
    order = {r: i for i, r in enumerate(ROLE_COLOR)}
    return (pd.DataFrame(rows).assign(o=lambda d: d.role.map(order).fillna(99))
            .sort_values(["o", "component"]).drop(columns="o").reset_index(drop=True))


def break_gaps(ts: pd.Series, y: pd.Series, min_gap_s: float = 30) -> tuple[list, list]:
    """x/y lists with a None where reports stop for a while, so separate runs are not joined."""
    if ts.empty:
        return [], []
    d = ts.diff().dt.total_seconds()
    gap = max(min_gap_s, 3 * float(d.median())) if d.notna().any() else min_gap_s
    xs, ys = [], []
    for t, v, dt in zip(ts, y, d):
        if pd.notna(dt) and dt > gap:
            xs.append(t); ys.append(None)
        xs.append(t); ys.append(None if pd.isna(v) else float(v))
    return xs, ys


def _recent_median(g: pd.DataFrame, col: pd.Series, n: int = 6) -> float:
    return float(col[g.index].tail(n).median())


def throughput_title(m: pd.DataFrame) -> str:
    rate = rows_per_sec(m)
    prod = m[~m.component.map(is_query) & (m.component != "forecast_producer")]
    q1 = m[m.component.str.startswith("Q1-")]
    p = _recent_median(prod, rate) if not prod.empty else None
    q = _recent_median(q1, rate) if not q1.empty else None
    if p is not None and q is not None and p > 0:
        verb = "keeps up" if q >= 0.9 * p else "falls behind"
        return f"Q1 {verb}: it reads {q:,.0f} rows/s while the producer sends {p:,.0f} msg/s"
    if p is not None:
        tgt = prod.target_rate.dropna().iloc[-1] if "target_rate" in prod and prod.target_rate.notna().any() else None
        name = prod.component.iloc[-1].replace("_", " ").capitalize()
        return f"{name} sends {p:,.0f} msg/s" + (f" (target {tgt:,.0f})" if tgt else "")
    if q is not None:
        return f"Q1 processes {q:,.0f} rows/s"
    return "Rows per second"


def duration_title(m: pd.DataFrame) -> str:
    q = m[m.component.map(is_query)].dropna(subset=["batch_duration_ms"])
    if q.empty:
        return "Micro-batch duration"
    med = q.groupby("component").batch_duration_ms.median().sort_values()
    return f"{med.index[-1]} is the slowest query: median {med.iloc[-1]:,.0f} ms per micro-batch"


def dropped_title(m: pd.DataFrame) -> str:
    if "num_rows_dropped_by_watermark" not in m:
        return "Rows dropped by the watermark"
    q = m[m.component.map(is_query)]
    tot = q.groupby("component").num_rows_dropped_by_watermark.sum()
    if tot.sum() == 0:
        return "No row was dropped by the watermark"
    top = tot.idxmax()
    inp = q[q.component == top].num_input_rows.sum()
    share = f" ({tot[top] / inp:.2%} of its input)" if inp else ""
    return f"{int(tot.sum()):,} late rows dropped by the watermark; {top} dropped the most{share}"


def state_title(m: pd.DataFrame) -> str:
    q = m[m.component.map(is_query)].dropna(subset=["state_rows"]) if "state_rows" in m else m.iloc[0:0]
    if q.empty:
        return "State store size"
    last = q.groupby("component").state_rows.last().sort_values()
    return f"{last.index[-1]} keeps the most state: {int(last.iloc[-1]):,} rows"


# ------------------------------------------------------------------ replay control (T24) ---
CONTROL_TOPIC = "control.replay"
RATE_LIMITS = (50, 50_000)          # msg/s the panel accepts
CONFIRM_WAIT_S = 25                 # the producer reports every 10 s; allow two reports + slack


def _iso_z(t) -> str:
    ts = pd.Timestamp(t)
    ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def control_command(command: str, *, now, rate: int | None = None, to_ts=None) -> dict:
    """A control.replay message (CONTROL_SCHEMA: command, rate, to_ts, issued_ts)."""
    if command not in ("set_rate", "pause", "resume", "jump"):
        raise ValueError(f"unknown command {command!r}")
    if command == "set_rate" and not (rate and RATE_LIMITS[0] <= int(rate) <= RATE_LIMITS[1]):
        raise ValueError(f"rate must be between {RATE_LIMITS[0]} and {RATE_LIMITS[1]} msg/s")
    if command == "jump" and to_ts is None:
        raise ValueError("jump needs to_ts")
    return {"command": command, "rate": int(rate) if command == "set_rate" else None,
            "to_ts": _iso_z(to_ts) if command == "jump" else None, "issued_ts": _iso_z(now)}


def send_control(cmd: dict, bootstrap: str | None = None, timeout_s: float = 5) -> None:
    """Write one command to control.replay and wait for Kafka to acknowledge it."""
    from confluent_kafka import Producer
    errors: list = []
    p = Producer({"bootstrap.servers": bootstrap or os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
                  "message.timeout.ms": int(timeout_s * 1000)})
    p.produce(CONTROL_TOPIC, json.dumps(cmd).encode(), on_delivery=lambda err, _m: errors.append(err))
    p.flush(timeout_s)
    if not errors:
        raise RuntimeError("Kafka did not acknowledge the command (is Kafka running on localhost:9092?)")
    if errors[0] is not None:
        raise RuntimeError(f"Kafka rejected the command: {errors[0]}")


def producer_state(m: pd.DataFrame, now) -> dict | None:
    """Latest replay_producer report: run, paused, rate, event time, replay range, running or not."""
    p = m[m.component == "replay_producer"] if not m.empty else m
    if p.empty:
        return None
    last = p.iloc[-1]
    age = (pd.Timestamp(now) - last.ts).total_seconds()

    def val(k):
        v = last.get(k)
        return None if v is None or (isinstance(v, float) and pd.isna(v)) else v
    return {"run_id": val("run_id"), "ts": last.ts, "age_s": age,
            "running": age <= STALE_AFTER_S["replay_producer"], "paused": _truthy(val("paused")),
            "rate": val("target_rate"), "event_ts": val("event_ts"),
            "replay_start": val("replay_start"), "replay_end": val("replay_end")}


def confirm_status(sent: dict | None, state: dict | None, now) -> tuple[str, str] | None:
    """Did the producer apply the last command? -> (level, text); level in ok / wait / fail.
    sent = {"cmd": control_command(...), "at": datetime}. Confirmation = a report after the command
    that shows its effect; for a jump (forward or backward) any later report counts."""
    if not sent:
        return None
    cmd, at = sent["cmd"], pd.Timestamp(sent["at"])
    name = cmd["command"]
    if state and state["ts"] > at:
        if ((name == "pause" and state["paused"]) or (name == "resume" and not state["paused"])
                or (name == "set_rate" and state["rate"] == cmd["rate"]) or name == "jump"):
            return "ok", f"Producer confirmed **{name}** at {state['ts']:%H:%M:%S} UTC"
    waited = (pd.Timestamp(now) - at).total_seconds()
    if waited <= CONFIRM_WAIT_S:
        return "wait", f"Sent **{name}** {waited:.0f} s ago; waiting for the producer's next report (every 10 s)"
    return "fail", (f"No confirmation for **{name}** after {waited:.0f} s. Is the producer running without "
                    "`--no-control`, and listening to `control.replay`?")


# ------------------------------------------------------------------ season vs normal, trends (T24)
# Written by Beesan's batch: B3 -> season_vs_normal, B4 -> trends (docs/CONTRACTS.md §4).
SEASON_START_MONTH = 9          # contracts/thresholds.yaml season.start_month: day_of_season 1 = 1 Sep
SIGNIFICANT_P = 0.05            # Mann-Kendall two-sided p below this = significant trend
TREND_METRICS = {               # metric -> (label, unit, unit per decade)
    "season_rain_mm": ("Season rainfall", "mm", "mm per decade"),
    "frost_hours": ("Frost hours", "h", "h per decade"),
    "heat_hours": ("Heat hours", "h", "h per decade"),
    "longest_dry_spell": ("Longest dry spell (Oct-Apr)", "days", "days per decade"),
    "sowing_open_doy": ("Sowing window opens", "day of season", "days per decade"),
}


def season_start(season: str) -> pd.Timestamp:
    """'2021-22' -> 2021-09-01 (day_of_season 1)."""
    return pd.Timestamp(year=int(season[:4]), month=SEASON_START_MONTH, day=1)


def doy_to_date(season: str, doy):
    """day_of_season (int or Series) -> date; day 1 = 1 Sep of the season's first year."""
    return season_start(season) + pd.to_timedelta(doy - 1, unit="D")


def read_seasons(db) -> list[str]:
    """Seasons with governorate curves that start on 1 Sep, newest first. The first season of the data
    (2000-01) starts in January, so its cumulative curve would wrongly look far below normal."""
    rows = db.season_vs_normal.aggregate([
        {"$match": {"scope": "gov"}},
        {"$group": {"_id": "$season", "first_day": {"$min": "$day_of_season"}}},
    ])
    return sorted((r["_id"] for r in rows if r["first_day"] == 1), reverse=True)


def read_season_curves(db, season: str) -> pd.DataFrame:
    """Every governorate's cumulative-rain curve for one season, with its normal band."""
    cols = {"_id": 0, "scope_id": 1, "day_of_season": 1, "cum_rain_mm": 1, "p20": 1, "median": 1, "p80": 1,
            "below_p20": 1}
    df = pd.DataFrame(list(db.season_vs_normal.find({"scope": "gov", "season": season}, cols)))
    if df.empty:
        return df
    df = df.rename(columns={"scope_id": "gov_code"})
    return df.sort_values(["gov_code", "day_of_season"]).reset_index(drop=True)


def season_snapshot(curves: pd.DataFrame, doy: int) -> pd.DataFrame:
    """One row per governorate at day `doy` (or its last day before it), with rain as % of the median.
    pct_of_median is NaN where the normal median is 0 (early September: no rain is normal)."""
    if curves.empty:
        return curves
    upto = curves[curves.day_of_season <= doy]
    snap = upto.sort_values("day_of_season").groupby("gov_code", as_index=False).last()
    med = snap["median"].where(snap["median"] > 0)
    snap["pct_of_median"] = 100 * snap["cum_rain_mm"] / med
    snap["below_p20"] = snap["cum_rain_mm"] < snap["p20"]
    return snap.sort_values("pct_of_median", na_position="first").reset_index(drop=True)


def season_title(snap: pd.DataFrame, names: dict, season: str, doy: int) -> str:
    """Insight title for the governorate bar chart."""
    day = doy_to_date(season, doy)
    s = snap.dropna(subset=["pct_of_median"])
    if s.empty:
        return f"{season}: not enough rain yet by {day:%d %b} to compare with normal"
    dry = snap[snap.below_p20]
    driest = s.iloc[0]
    if len(dry):
        return (f"{season}, by {day:%d %b}: {len(dry)} of {len(snap)} governorates are below the dry 20th "
                f"percentile; driest is {names.get(driest.gov_code, driest.gov_code)} at "
                f"{driest.pct_of_median:.0f}% of normal")
    return (f"{season}, by {day:%d %b}: every governorate is within or above its normal range; lowest is "
            f"{names.get(driest.gov_code, driest.gov_code)} at {driest.pct_of_median:.0f}% of normal")


def curve_title(curve: pd.DataFrame, name: str, season: str, doy: int) -> str:
    """Insight title for one governorate's cumulative curve."""
    row = season_snapshot(curve, doy)
    if row.empty:
        return f"{name}: no data for {season}"
    r = row.iloc[0]
    day = doy_to_date(season, int(r.day_of_season))
    if pd.isna(r.pct_of_median):
        return f"{name} {season}: {r.cum_rain_mm:,.0f} mm by {day:%d %b}; the normal is still 0 mm"
    where = ("below the dry 20th percentile" if r.cum_rain_mm < r.p20 else
             "above the wet 80th percentile" if r.cum_rain_mm > r.p80 else "inside the normal range")
    return (f"{name} {season}: {r.cum_rain_mm:,.0f} mm by {day:%d %b}, {r.pct_of_median:.0f}% of the median, "
            f"{where}")


def read_trends(db, metric: str, scope: str = "gov") -> pd.DataFrame:
    cols = {"_id": 0, "scope_id": 1, "n_seasons": 1, "mk_s": 1, "mk_z": 1, "mk_p": 1,
            "sen_slope_per_decade": 1, "series": 1}
    df = pd.DataFrame(list(db.trends.find({"scope": scope, "metric": metric}, cols)))
    if df.empty:
        return df
    df["significant"] = df["mk_p"] < SIGNIFICANT_P
    return df.sort_values("sen_slope_per_decade").reset_index(drop=True)


def trend_series(series: list[dict]) -> pd.DataFrame:
    """[{season, value}] -> season, year (season start), value; sorted by season."""
    df = pd.DataFrame(series or [], columns=["season", "value"])
    df["year"] = df["season"].str[:4].astype(int)
    return df.sort_values("year").reset_index(drop=True)


def sen_line(s: pd.DataFrame, slope_per_decade: float) -> pd.Series:
    """Theil-Sen line through the series: slope from B4, intercept = median(y - slope * x)."""
    if s.empty:
        return pd.Series(dtype=float)
    b = slope_per_decade / 10.0
    a = (s["value"] - b * s["year"]).median()
    return a + b * s["year"]


def trends_title(t: pd.DataFrame, names: dict, metric: str) -> str:
    label, _, per_dec = TREND_METRICS[metric]
    sig = t[t.significant]
    if sig.empty:
        return f"{label}: no governorate has a significant trend (Mann-Kendall p < {SIGNIFICANT_P})"
    up, down = (sig.sen_slope_per_decade > 0).sum(), (sig.sen_slope_per_decade < 0).sum()
    top = sig.iloc[sig.sen_slope_per_decade.abs().argmax()]
    parts = [f"{n} {w}" for n, w in ((up, "rising"), (down, "falling")) if n]
    return (f"{label}: significant trend in {len(sig)} of {len(t)} governorates ({', '.join(parts)}); "
            f"strongest {names.get(top.scope_id, top.scope_id)} {top.sen_slope_per_decade:+,.1f} {per_dec}")


def trend_title(row, name: str, metric: str) -> str:
    label, _, per_dec = TREND_METRICS[metric]
    verdict = (f"significant (p = {row.mk_p:.3f})" if row.mk_p < SIGNIFICANT_P
               else f"not significant (p = {row.mk_p:.2f})")
    return f"{name}, {label.lower()}: {row.sen_slope_per_decade:+,.1f} {per_dec} over {row.n_seasons} seasons, {verdict}"


# ------------------------------------------------------------------ PDS evaluation (T24) ---
# Written by Beesan's batch B5 -> pds_metrics (docs/CONTRACTS.md §4, parameters in §6). For each structure
# the page compares what the parameters guarantee with what was measured against the exact baseline.
PDS = {   # structure -> (title, parameter, default value, observed field, guarantee label, observed label)
    "bloom": ("Bloom filter: duplicate event_ids", "p", 0.01, "fpr_observed",
              "target false-positive rate p", "observed false-positive rate"),
    "cms": ("Count-Min Sketch + Top-K: alert counts", "eps", 0.001, "abs_error",
            "error bound ε·N", "mean error of the top 10"),
    "hll": ("HyperLogLog: distinct stations per governorate", "rsd", 0.02, "rel_error",
            "target relative error (rsd)", "observed relative error"),
}


RATE_TOLERANCE = 0.10          # Bloom / HLL: measured up to 10 % above the target still matches it


def read_pds(db) -> pd.DataFrame:
    cols = {"_id": 0, "structure": 1, "experiment": 1, "scale": 1, "params": 1, "n_items": 1,
            "approx_value": 1, "exact_value": 1, "abs_error": 1, "rel_error": 1, "fpr_observed": 1,
            "mem_bytes_approx": 1, "mem_bytes_exact": 1, "time_ms_approx": 1, "time_ms_exact": 1, "run_ts": 1}
    return pd.DataFrame(list(db.pds_metrics.find({}, cols)))


def pds_accuracy(df: pd.DataFrame, structure: str, scale: int) -> pd.DataFrame:
    """One row per parameter value: param, guarantee, observed, within (observed <= guarantee), memory."""
    _, key, _, field, _, _ = PDS[structure]
    d = df[(df.structure == structure) & (df.scale == scale)].copy()
    if d.empty:
        return pd.DataFrame(columns=["param", "guarantee", "observed", "within", "mem_bytes_approx",
                                     "mem_bytes_exact", "n_items"])
    d["param"] = d.params.map(lambda p: float(p[key]))
    # CMS guarantees an absolute error <= eps * N (N = stream length); the others are rates
    d["guarantee"] = d.param * d.n_items if structure == "cms" else d.param
    d["observed"] = d[field].astype(float)
    # Bloom p and HLL rsd are expected values, not bounds: allow sampling noise (Bloom is measured on
    # 10,000 unseen probes). The Count-Min bound eps * N is a hard bound (with probability 1 - delta).
    slack = 1.0 if structure == "cms" else 1 + RATE_TOLERANCE
    d["within"] = d.observed <= d.guarantee * slack
    return d.sort_values("param")[["param", "guarantee", "observed", "within", "mem_bytes_approx",
                                    "mem_bytes_exact", "n_items"]].reset_index(drop=True)


def fmt_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if abs(n) < 1024 or unit == "GB":
            return f"{n:,.0f} {unit}" if unit == "B" else f"{n:,.1f} {unit}"
        n /= 1024
    return f"{n:,.1f} GB"


def pds_title(acc: pd.DataFrame, structure: str) -> str:
    """Insight title for one structure: is every measured error within its guarantee, and the memory saved."""
    if acc.empty:
        return f"{PDS[structure][0]}: no rows at this scale"
    name, key, default = PDS[structure][:3]
    row = acc.iloc[(acc.param - default).abs().argmin()]
    held = "all within" if acc.within.all() else f"{(~acc.within).sum()} of {len(acc)} above"
    ratio = row.mem_bytes_exact / row.mem_bytes_approx
    mem = (f"{ratio:,.0f}× less memory than exact" if ratio >= 1.5 else
           f"{1 / ratio:,.1f}× more memory than exact, which is small here (few distinct values)" if ratio < 1 else
           "about the same memory as exact")
    return f"{name.split(':')[0]}: measured error {held} the guarantee; at {key} = {row.param:g} it uses {mem}"


# ------------------------------------------------------------------ governorates (T24, Q4) -
LOCAL_UTC_OFFSET_H = 2            # contracts/thresholds.yaml local_day.utc_offset_hours (fixed UTC+2)
EVENT_LABEL = {"frost_hour": "Frost hours (< 0 °C)", "heat_hour": "Heat hours (> 35 °C)",
               "wet_hour": "Wet hours (≥ 1 mm)"}


def read_gov_windows(db, stream: str) -> pd.DataFrame:
    """Q4 output (`governorate_windows`): one row per governorate and local day, newest first. Exact
    columns (`*_exact`, `top10_exact`) exist only where Beesan's batch filled them."""
    cols = {"_id": 0, "gov_code": 1, "window_start": 1, "window_end": 1, "active_stations_hll": 1,
            "alert_stations_hll": 1, "n_readings": 1, "rsd": 1, "top10_cms": 1, "active_stations_exact": 1,
            "alert_stations_exact": 1, "top10_exact": 1}
    df = pd.DataFrame(list(db.governorate_windows.find({"stream": stream}, cols)))
    if df.empty:
        return df
    df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
    df["day"] = local_day(df["window_start"])
    for c in ("active_stations_hll", "alert_stations_hll", "n_readings", "active_stations_exact",
              "alert_stations_exact"):
        df[c] = pd.to_numeric(df[c], errors="coerce") if c in df else float("nan")
    return df.sort_values(["window_start", "gov_code"], ascending=[False, True]).reset_index(drop=True)


def local_day(window_start: pd.Series) -> pd.Series:
    """Q4 windows start at 00:00 local (22:00 UTC the day before) -> the local calendar day."""
    return (window_start + pd.Timedelta(hours=LOCAL_UTC_OFFSET_H)).dt.tz_localize(None).dt.normalize()


def gov_day_options(df: pd.DataFrame, stream: str) -> tuple[pd.DataFrame, int]:
    """Days newest first with the hours they cover (readings per active station), and the default index:
    the newest day for live (today is always partial), the newest complete day (>= 23 h) for a replay,
    whose first and last day are usually cut by the replay range."""
    if df.empty:
        return pd.DataFrame(columns=["day", "hours"]), 0
    d = df.groupby("day", as_index=False).agg(n=("n_readings", "sum"), a=("active_stations_hll", "sum"))
    d["hours"] = (d.n / d.a.where(d.a > 0)).fillna(0).round().clip(upper=24).astype(int)
    d = d.sort_values("day", ascending=False).reset_index(drop=True)[["day", "hours"]]
    full = d.index[d.hours >= 23]
    return d, (int(full[0]) if stream == "replay" and len(full) else 0)


def gov_day(df: pd.DataFrame, day, names: dict) -> pd.DataFrame:
    """One row per governorate on a local day, most alert stations first, with the alert share."""
    d = df[df.day == pd.Timestamp(day)].copy()
    if d.empty:
        return d
    d["name"] = d.gov_code.map(names).fillna(d.gov_code)
    d["share"] = (d.alert_stations_hll / d.active_stations_hll.where(d.active_stations_hll > 0)).clip(upper=1)
    return d.sort_values(["alert_stations_hll", "share", "name"], ascending=[False, False, True]).reset_index(drop=True)


def gov_day_title(snap: pd.DataFrame, day) -> str:
    """Insight title for the governorate bar chart."""
    when = f"{pd.Timestamp(day):%d %b %Y}"
    if snap.empty:
        return f"{when}: no governorate data"
    total = int(snap.alert_stations_hll.sum())
    if total == 0:
        return f"{when}: no station had a frost, heat or wet hour in any of the {len(snap)} governorates"
    top = snap.iloc[0]
    hit = int((snap.alert_stations_hll > 0).sum())
    share = f" ({top.share:.0%} of its {int(top.active_stations_hll)} active)" if pd.notna(top.share) else ""
    return (f"{when}: {top['name']} had the most stations with alert hours, {int(top.alert_stations_hll)}"
            f"{share}; {hit} of {len(snap)} governorates were hit")


def gov_daily_totals(df: pd.DataFrame) -> pd.DataFrame:
    """Stations with alert hours per local day, summed over governorates (HLL counts per governorate are
    disjoint: a station belongs to one governorate), oldest first."""
    if df.empty:
        return pd.DataFrame(columns=["day", "alert_stations", "active_stations"])
    t = df.groupby("day", as_index=False).agg(alert_stations=("alert_stations_hll", "sum"),
                                               active_stations=("active_stations_hll", "sum"))
    return t.sort_values("day").reset_index(drop=True)


def top10_table(row) -> pd.DataFrame:
    """Top-10 stations of one governorate-day: CMS estimate, and the exact count where the batch has it.
    A Count-Min Sketch never underestimates, so est_hours >= exact_hours."""
    cms = row.get("top10_cms") if hasattr(row, "get") else None
    if not isinstance(cms, list) or not cms:
        return pd.DataFrame(columns=["rank", "station_id", "event_type", "est_hours", "exact_hours"])
    t = pd.DataFrame(cms).rename(columns={"est_count": "est_hours"})
    exact = row.get("top10_exact")
    if isinstance(exact, list) and exact:
        e = pd.DataFrame(exact).rename(columns={"count": "exact_hours"})
        t = t.merge(e[["station_id", "event_type", "exact_hours"]], on=["station_id", "event_type"], how="left")
    else:
        t["exact_hours"] = float("nan")
    t = t.sort_values(["est_hours", "station_id"], ascending=[False, True]).head(10).reset_index(drop=True)
    t.insert(0, "rank", range(1, len(t) + 1))
    return t[["rank", "station_id", "event_type", "est_hours", "exact_hours"]]


def top10_title(t: pd.DataFrame, name: str, day) -> str:
    when = f"{pd.Timestamp(day):%d %b}"
    if t.empty:
        return f"{name}, {when}: no station had an alert hour"
    r = t.iloc[0]
    kind = EVENT_LABEL.get(r.event_type, r.event_type).split(" (")[0].lower()
    return f"{name}, {when}: {r.station_id} leads with ~{int(r.est_hours)} {kind} (Count-Min estimate)"
