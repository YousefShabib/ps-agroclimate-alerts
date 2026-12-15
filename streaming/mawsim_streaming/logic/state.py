"""Q3 pure logic: per-station dry streak and sowing window. No Spark here, so it is unit-testable.

State (a plain dict) per station:
  season, cur_day, cur_day_rain, dry_streak, dry_start, last10 (list of [day, mm]),
  sowing_open_date, season_rain
A local day (UTC+2) is "closed" when the first reading of a later local day arrives.
"""
import json
from dataclasses import dataclass
from datetime import date, datetime, timedelta



@dataclass
class StateConfig:
    offset_h: int = 2
    start_month: int = 9
    wet_months: tuple = (10, 11, 12, 1, 2, 3, 4)
    dry_below_mm: float = 1.0
    min_consecutive: int = 10
    sow_rain_mm: float = 25.0
    sow_within_days: int = 10

    @classmethod
    def from_thresholds(cls, th: dict) -> "StateConfig":
        a = th["alerts"]
        return cls(offset_h=th["local_day"]["utc_offset_hours"],
                   start_month=th["season"]["start_month"],
                   wet_months=tuple(th["season"]["wet_months"]),
                   dry_below_mm=a["dry_spell"]["dry_day_below_mm"],
                   min_consecutive=a["dry_spell"]["min_consecutive_days"],
                   sow_rain_mm=a["sowing_window_open"]["rain_mm"],
                   sow_within_days=a["sowing_window_open"]["within_days"])


def new_state() -> dict:
    return {"season": None, "cur_day": None, "cur_day_rain": 0.0, "dry_streak": 0, "dry_start": None,
            "last10": [], "sowing_open_date": None, "season_rain": 0.0}


def local_day(ts: datetime, offset_h: int = 2) -> date:
    return (ts + timedelta(hours=offset_h)).date()


def local_day_start_utc(day: date, offset_h: int = 2) -> datetime:
    return datetime(day.year, day.month, day.day) - timedelta(hours=offset_h)


def season_label(day: date, start_month: int = 9) -> str:
    y = day.year if day.month >= start_month else day.year - 1
    return f"{y}-{(y + 1) % 100:02d}"


def iso_z(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _d(s):
    return date.fromisoformat(s) if isinstance(s, str) else s


def close_day(state: dict, day: date, rain_mm: float, cfg: StateConfig) -> list:
    """Closes local `day` with total `rain_mm`. Mutates `state`; returns a list of alert dicts
    (type, severity, window_start, window_end, value, threshold, unit)."""
    alerts = []
    season = season_label(day, cfg.start_month)
    if state["season"] != season:
        state.update(season=season, season_rain=0.0, sowing_open_date=None,
                     dry_streak=0, dry_start=None, last10=[])


    if day.month in cfg.wet_months and rain_mm < cfg.dry_below_mm:
        if state["dry_streak"] == 0:
            state["dry_start"] = day.isoformat()
        state["dry_streak"] += 1
        if state["dry_streak"] == cfg.min_consecutive:
            ws = local_day_start_utc(_d(state["dry_start"]), cfg.offset_h)
            we = local_day_start_utc(day + timedelta(days=1), cfg.offset_h)
            alerts.append({"type": "dry_spell", "severity": "warning", "window_start": iso_z(ws),
                           "window_end": iso_z(we), "value": float(state["dry_streak"]),
                           "threshold": float(cfg.min_consecutive), "unit": "days"})
    else:
        state["dry_streak"] = 0
        state["dry_start"] = None



    state["last10"].append([day.isoformat(), float(rain_mm)])
    span_start = day - timedelta(days=cfg.sow_within_days - 1)
    state["last10"] = [x for x in state["last10"] if _d(x[0]) >= span_start][-cfg.sow_within_days:]
    state["season_rain"] += float(rain_mm)
    total = sum(x[1] for x in state["last10"])
    if state["sowing_open_date"] is None and total >= cfg.sow_rain_mm:
        state["sowing_open_date"] = day.isoformat()
        first = _d(state["last10"][0][0])
        alerts.append({"type": "sowing_window_open", "severity": "info",
                       "window_start": iso_z(local_day_start_utc(first, cfg.offset_h)),
                       "window_end": iso_z(local_day_start_utc(day + timedelta(days=1), cfg.offset_h)),
                       "value": float(total), "threshold": float(cfg.sow_rain_mm), "unit": "mm"})
    return alerts



def process_rows(state: dict, rows, cfg: StateConfig):
    """rows: iterable of (ts: naive-UTC datetime, precip: float|None), any order.
    Returns (alerts, n_late_dropped). Mutates `state`."""
    alerts, late = [], 0
    for ts, precip in sorted(rows, key=lambda r: r[0]):
        day = local_day(ts, cfg.offset_h)
        if state["cur_day"] is None:
            state["cur_day"], state["cur_day_rain"] = day.isoformat(), 0.0
        cur = _d(state["cur_day"])
        if day < cur:
            late += 1
            continue
        if day > cur:
            alerts += close_day(state, cur, state["cur_day_rain"], cfg)
            state["cur_day"], state["cur_day_rain"] = day.isoformat(), 0.0
        state["cur_day_rain"] += float(precip or 0.0)
    return alerts, late


def state_to_tuple(st: dict) -> tuple:
    """Order must match STATE_SCHEMA."""
    return (st["season"], st["cur_day"], float(st["cur_day_rain"]), int(st["dry_streak"]), st["dry_start"],
            json.dumps(st["last10"]), st["sowing_open_date"], float(st["season_rain"]))


def state_from_tuple(t) -> dict:
    return {"season": t[0], "cur_day": t[1], "cur_day_rain": t[2] or 0.0, "dry_streak": t[3] or 0,
            "dry_start": t[4], "last10": json.loads(t[5]) if t[5] else [], "sowing_open_date": t[6],
            "season_rain": t[7] or 0.0}


STATE_SCHEMA = ("season string, cur_day string, cur_day_rain double, dry_streak int, dry_start string, "
                "last10 string, sowing_open_date string, season_rain double")


