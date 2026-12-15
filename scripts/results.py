"""T36: key results for the report and slides, from Beesan's batch output (B1-B5) and the official replay.

Reads the batch Parquet (analytics/data_batch/) and MongoDB (season_vs_normal, trends, pds_metrics), then
writes docs/RESULTS.md (every number in it comes from this script) and four figures in docs/results/.
Section 6 (official replay through Kafka and Q1-Q4) is added when MongoDB has readings of that replay
and `runs/` has its producer summary.

    PYTHONPATH=analytics python -m batch.run_all      # first, once (~15 min on a laptop)
    ./scripts/run_all.sh --fresh --start 2007-12-01 --end 2008-02-29 --rate 4000 --no-dashboard   # official replay
    python scripts/results.py                          # ~20 s
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from datetime import datetime, timedelta
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
import pyarrow.dataset as ds  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dashboard"))
from data import (  # noqa: E402
    PDS, RATE_TOLERANCE, TREND_METRICS, fmt_bytes, mongo_db, pds_accuracy, read_pds, read_season_curves,
    read_seasons, read_trends, season_snapshot,
)

BATCH = ROOT / "analytics" / "data_batch"
OUT_MD = ROOT / "docs" / "RESULTS.md"
FIG = ROOT / "docs" / "results"

# dataviz reference palette (light): series, emphasis, muted, status serious, inks
BLUE, ORANGE, MUTED, SERIOUS = "#257de0", "#f47230", "#b6d5f8", "#f18a59"
INK, INK_2, GRID, AXIS = "#1a1a1a", "#666666", "#e7e7e7", "#c2c2c2"
plt.rcParams.update({
    "font.size": 10, "axes.edgecolor": AXIS, "axes.labelcolor": INK_2, "xtick.color": INK_2,
    "ytick.color": INK_2, "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
    "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True, "figure.dpi": 150,
    "savefig.bbox": "tight", "axes.titleweight": "bold", "axes.titlesize": 11, "axes.titlelocation": "left",
})


# ------------------------------------------------------------------ numbers -----------------
OFFICIAL = ("2007-12-01", "2008-02-29")      # the replay recommended in section 2 and run with run_all.sh
LOCAL = timedelta(hours=2)                   # thresholds.yaml local_day.utc_offset_hours


def run_summary(start: str, end: str) -> dict | None:
    """Newest replay producer summary (runs/<run_id>.json) for exactly this range."""
    runs = [json.loads(p.read_text()) for p in (ROOT / "runs").glob("replay-*.json")]
    runs = [r for r in runs if r.get("start") == start and r.get("end") == end and r.get("finished_ts")]
    return max(runs, key=lambda r: r["started_ts"]) if runs else None


def _utc(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).replace(tzinfo=None)


def official_replay(db, start: str, end: str) -> dict | None:
    """Counts and pipeline numbers of the official replay (MongoDB `mawsim`, stream replay)."""
    run = run_summary(start, end)
    t0, t1 = datetime.fromisoformat(start), datetime.fromisoformat(end) + timedelta(days=1)
    rng = {"$gte": t0, "$lt": t1}
    # POWER hours are hour-ending: --start 2007-12-01 --end 2008-02-29 gives 01:00 on 1 Dec ... 00:00 on 1 Mar
    readings = db.readings_hourly.count_documents({"stream": "replay", "ts": {"$gt": t0, "$lte": t1}})
    if not run or not readings:
        return None
    win = {d["_id"]: d["n"] for d in db.window_aggregates.aggregate([
        {"$match": {"stream": "replay", "window_start": rng}}, {"$group": {"_id": "$metric", "n": {"$sum": 1}}}])}
    alerts = pd.DataFrame(list(db.alerts.aggregate([
        {"$match": {"stream": "replay", "window_start": rng}},
        {"$group": {"_id": "$type", "n": {"$sum": 1}, "st": {"$addToSet": "$station_id"}}},
        {"$project": {"type": "$_id", "n": 1, "stations": {"$size": "$st"}}}])))
    # frost nights: distinct stations with a frost alert whose 12 h window ends on that local date
    nights = pd.DataFrame(list(db.alerts.aggregate([
        {"$match": {"stream": "replay", "type": "frost", "window_start": rng}},
        {"$project": {"station_id": 1, "night": {"$dateToString": {
            "format": "%Y-%m-%d", "date": {"$add": ["$window_end", int(LOCAL.total_seconds() * 1000)]}}}}},
        {"$group": {"_id": "$night", "st": {"$addToSet": "$station_id"}}},
        {"$project": {"n": {"$size": "$st"}}}, {"$sort": {"n": -1}}, {"$limit": 1}])))
    gov = pd.DataFrame(list(db.governorate_windows.find(
        {"stream": "replay", "window_start": {"$gte": t0 - LOCAL, "$lt": t1}},
        {"_id": 0, "gov_code": 1, "window_start": 1, "alert_stations_hll": 1, "active_stations_hll": 1})))
    # pipeline metrics written while this run was processed (producer start -> last Q1 batch + margin)
    w0, w1 = _utc(run["started_ts"]) - timedelta(minutes=2), _utc(run["finished_ts"]) + timedelta(hours=2)
    m = pd.DataFrame(list(db.pipeline_metrics.find({"ts": {"$gte": w0, "$lt": w1}, "component": {"$regex": "^Q"}},
                                                   {"_id": 0})))
    q1 = m[(m.component == "Q1-replay") & (m.num_input_rows > 0)].sort_values("ts")
    cnt = m[m.component == "Q1-replay-counters"]
    queries = m[m.component.str.match(r"^Q\d+(-[A-Za-z0-9]+)*-replay$")]
    dur = queries.groupby("component").batch_duration_ms.median().sort_values()
    q1_rows = int(q1.num_input_rows.sum())
    q1_span = (q1.ts.max() - q1.ts.min()).total_seconds() if len(q1) > 1 else float("nan")
    return {
        "run": run, "readings": readings, "windows": win, "alerts": alerts, "gov": gov,
        "frost_night": (nights.iloc[0]["_id"], int(nights.iloc[0]["n"])) if not nights.empty else None,
        "q1_rows": q1_rows, "q1_rate": q1_rows / q1_span if q1_span == q1_span and q1_span > 0 else float("nan"),
        "q1_peak": float(q1.input_rows_per_sec.max()) if len(q1) else float("nan"),
        "q1_done_after_s": (q1.ts.max() - _utc(run["finished_ts"])).total_seconds() if len(q1) else float("nan"),
        "dup_dropped": int(cnt.get("dup_dropped", pd.Series(dtype=float)).sum()),
        "malformed": int(cnt.get("malformed", pd.Series(dtype=float)).sum()),
        "watermark_dropped": int(queries.num_rows_dropped_by_watermark.fillna(0).sum()),
        "watermark_by_query": queries.groupby("component").num_rows_dropped_by_watermark.sum()
                                     .loc[lambda s: s > 0].sort_values(ascending=False).astype(int),
        "batch_ms": dur,
    }


def official_section(o: dict, names: dict, frost: pd.DataFrame) -> str:
    run = o["run"]
    sent, secs = run["messages_sent"], (_utc(run["finished_ts"]) - _utc(run["started_ts"])).total_seconds()
    expected = run["originals"]
    a = o["alerts"].sort_values("n", ascending=False)
    a_t = pd.DataFrame({"Alert": a.type, "Alerts": a.n.map("{:,}".format), "Stations": a.stations.map("{:,}".format)})
    w_t = ", ".join(f"{n:,} `{k}`" for k, n in sorted(o["windows"].items()))
    g = o["gov"].copy()
    peak = ""
    if not g.empty:
        g["day"] = (pd.to_datetime(g.window_start) + LOCAL).dt.normalize()
        d = g.groupby("day")[["alert_stations_hll", "active_stations_hll"]].sum()
        d = d[d.active_stations_hll >= 900]
        if not d.empty:
            day = d.alert_stations_hll.idxmax()
            top = g[g.day == day].sort_values("alert_stations_hll", ascending=False).iloc[0]
            peak = (f"\n- **Governorates (Q4, HyperLogLog):** the most stations with frost, heat or wet hours on one day "
                    f"was {day:%d %b %Y}: {int(d.loc[day, 'alert_stations_hll']):,} of {int(d.loc[day, 'active_stations_hll']):,}; "
                    f"{names.get(top.gov_code, top.gov_code)} led with {int(top.alert_stations_hll)} stations.")
    night = ""
    if o["frost_night"]:
        nd, nn = o["frost_night"]
        bn = frost.loc[f"{run['start'][:4]}-{run['end'][2:4]}"] if f"{run['start'][:4]}-{run['end'][2:4]}" in frost.index else None
        night = (f"\n- **Cross-check with the batch:** the streaming frost alerts peak on the night ending {nd} with "
                 f"{nn} of 969 stations; the batch's worst night is "
                 + (f"{bn.worst_night} with {bn.worst_night_stations} stations." if bn is not None else "not in the batch table."))
    dur = "; ".join(f"{c.replace('-replay', '')} {v / 1000:.1f} s" for c, v in o["batch_ms"].items())
    wm = ", ".join(f"{c.replace('-replay', '')} {v:,}" for c, v in o["watermark_by_query"].items()) or "none"
    fp = (f" (the run injected no duplicates, so these are almost surely Bloom false positives: "
          f"{o['dup_dropped'] / sent:.3%} of readings, design rate 1%)") if run.get("dup_rate", 0) == 0 and o["dup_dropped"] else ""
    return f"""
## 6. Official replay through Kafka and Spark (Q1–Q4)
`./scripts/run_all.sh --fresh --start {run['start']} --end {run['end']} --rate {run['rate']:,.0f}` (run `{run['run_id']}`).

| | Value |
|---|---|
| Producer | {sent:,} messages in {secs / 60:.1f} min ({sent / secs:,.0f} msg/s) |
| Q1 → `readings_hourly` | **{o['readings']:,} of {expected:,} readings ({o['readings'] / expected:.3%})**; {o['malformed']:,} malformed, {o['dup_dropped']:,} dropped as duplicates by the Bloom filter{fp} |
| Q1 throughput | {o['q1_rate']:,.0f} rows/s on average, peak {o['q1_peak']:,.0f} rows/s; last micro-batch {o['q1_done_after_s']:,.0f} s after the producer finished |
| Q2 windows | {w_t} |
| State rows dropped by the 6 h watermark | {o['watermark_dropped']:,} ({wm}); see the note below |
| Median micro-batch duration | {dur} |

{md_table(a_t)}{night}{peak}
- **Why rows fall behind the watermark with no late data injected:** the replay squeezes about
  {sent / max(secs, 1) / 969:,.1f} hours of event time into each second, so one Q1 micro-batch carries up to
  {20_000 / 969:,.0f} hours (maxOffsetsPerTrigger 20,000), written to `weather.clean` in no time order. Q2 cuts
  that topic at other offsets, so a few rows arrive one batch after newer rows have already moved the watermark
  more than 6 h ahead. The counts are window state rows (one reading feeds up to 12 sliding windows), not readings.
  In the live stream one hour of event time takes one hour, so this cannot happen there.
"""


def frost_by_season() -> pd.DataFrame:
    """Per season: station-days with >= 2 frost hours (the frost alert needs 2 h below 0 °C), station-days
    at or below -2 °C (severe), stations with any frost, and the worst night."""
    d = pd.read_parquet(BATCH / "b2_daily", columns=["station_id", "season", "local_date", "frost_hours", "t2m_min"])
    d["season"] = d["season"].astype(str)
    frost = d[d.frost_hours >= 2]
    g = pd.DataFrame({
        "frost_days": frost.groupby("season").size(),
        "severe_days": d[d.t2m_min <= -2].groupby("season").size(),
        "stations": frost.groupby("season").station_id.nunique(),
    }).fillna(0).astype(int)
    nights = frost.groupby(["season", "local_date"]).station_id.nunique().reset_index()
    worst = nights.sort_values("station_id").groupby("season").tail(1).set_index("season")
    g["worst_night"] = worst.local_date.astype(str)
    g["worst_night_stations"] = worst.station_id
    full = [s for s in g.index if s not in ("2000-01",) and s <= "2025-26"]   # complete seasons only
    return g.loc[full].sort_values("frost_days", ascending=False)


def monthly(season: str) -> pd.DataFrame:
    d = pd.read_parquet(BATCH / "b2_daily", columns=["season", "local_date", "frost_hours", "t2m_min", "daily_rain_mm"],
                        filters=[("season", "=", season)])
    d["month"] = pd.to_datetime(d.local_date).dt.to_period("M")
    m = d.groupby("month")
    return pd.DataFrame({"frost_days": m.frost_hours.apply(lambda v: (v >= 2).sum()),
                         "severe_days": m.t2m_min.apply(lambda v: (v <= -2).sum()),
                         "heavy_rain_days": m.daily_rain_mm.apply(lambda v: (v >= 20).sum())})


def dry_seasons(db, names: dict) -> pd.DataFrame:
    rows = []
    for s in read_seasons(db):
        c = read_season_curves(db, s)
        if c.day_of_season.max() < 365:
            continue                                     # season still running
        snap = season_snapshot(c, 366)
        driest = snap.dropna(subset=["pct_of_median"]).iloc[0]
        rows.append((s, int(snap.below_p20.sum()), snap.pct_of_median.median(),
                     names.get(driest.gov_code, driest.gov_code), driest.pct_of_median))
    return pd.DataFrame(rows, columns=["season", "dry_govs", "median_pct", "driest", "driest_pct"]) \
        .sort_values("median_pct").reset_index(drop=True)


def trend_summary(db, names: dict) -> pd.DataFrame:
    rows = []
    for m, (label, _, per_dec) in TREND_METRICS.items():
        t, st = read_trends(db, m), read_trends(db, m, scope="station")
        sig = t[t.significant]
        top = sig.reindex(sig.sen_slope_per_decade.abs().sort_values(ascending=False).index).head(1)
        rows.append(dict(metric=label, per_dec=per_dec, govs_sig=len(sig), govs=len(t),
                         up=int((sig.sen_slope_per_decade > 0).sum()), down=int((sig.sen_slope_per_decade < 0).sum()),
                         stations_sig=int(st.significant.sum()), stations=len(st),
                         top=(f"{names.get(top.iloc[0].scope_id)} {top.iloc[0].sen_slope_per_decade:+,.1f} "
                              f"(p = {top.iloc[0].mk_p:.3f})") if len(top) else "-",
                         n_seasons=int(t.n_seasons.max())))
    return pd.DataFrame(rows)


def batch_runtime() -> str:
    log = ROOT / "logs" / "batch_full.log"
    if not log.exists():
        return "not recorded"
    txt = log.read_text(errors="ignore")
    a = re.search(r"^start (.+)$", txt, re.M)
    b = re.search(r"^exit 0 at (.+)$", txt, re.M)
    if not (a and b):
        return "not recorded"
    f = "%a %b %d %H:%M:%S %Z %Y"
    sec = (datetime.strptime(b.group(1), f) - datetime.strptime(a.group(1), f)).total_seconds()
    return f"{int(sec // 60)} min {int(sec % 60)} s"


# ------------------------------------------------------------------ figures -----------------
def fig_frost(frost: pd.DataFrame, pick: str) -> None:
    f = frost.sort_index()
    fig, ax = plt.subplots(figsize=(8, 3.2))
    colors = [BLUE if s == pick else MUTED for s in f.index]
    ax.bar(f.index, f.frost_days, color=colors, width=0.75)
    ax.set_title(f"{pick} had the most frost: {f.loc[pick, 'frost_days']:,} station-days, "
                 f"{f.loc[pick, 'frost_days'] / f.drop(pick).frost_days.max():.1f}× the next season")
    ax.set_ylabel("Station-days with ≥ 2 frost hours")
    ax.tick_params(axis="x", rotation=60, labelsize=8)
    ax.grid(axis="x", visible=False)
    fig.savefig(FIG / "frost_by_season.png")
    plt.close(fig)


def fig_dry(db, names: dict, season: str) -> None:
    snap = season_snapshot(read_season_curves(db, season), 366).dropna(subset=["pct_of_median"])
    snap = snap.sort_values("pct_of_median", ascending=False)
    fig, ax = plt.subplots(figsize=(7, 4.4))
    colors = [SERIOUS if d else BLUE for d in snap.below_p20]
    y = [names.get(c, c) for c in snap.gov_code]
    ax.barh(y, snap.pct_of_median, color=colors, height=0.7)
    for yi, (v, dry) in enumerate(zip(snap.pct_of_median, snap.below_p20)):
        ax.text(v + 1.5, yi, f"{v:.0f}%" + ("  ▼ dry" if dry else ""), va="center", fontsize=8, color=INK_2)
    ax.axvline(100, color=INK_2, lw=1, ls=":")
    ax.text(100, len(snap) - 0.3, " normal (median)", fontsize=8, color=INK_2, va="bottom")
    ax.set_xlim(0, max(110, snap.pct_of_median.max() + 25))
    ax.set_ylim(-0.6, len(snap) + 0.6)                   # headroom for the "normal" label
    ax.set_xlabel("Season rainfall, % of the 2001-02 to 2024-25 median")
    ax.set_title(f"{season}: {int(snap.below_p20.sum())} of {len(snap)} governorates ended below the dry "
                 "20th percentile")
    ax.grid(axis="y", visible=False)
    fig.savefig(FIG / f"season_vs_normal_{season}.png")
    plt.close(fig)


def fig_trend(db, names: dict, metric: str) -> None:
    t = read_trends(db, metric).sort_values("sen_slope_per_decade")
    label, _, per_dec = TREND_METRICS[metric]
    fig, ax = plt.subplots(figsize=(7, 4.4))
    y = [names.get(c, c) for c in t.scope_id]
    for yi, (v, sig) in enumerate(zip(t.sen_slope_per_decade, t.significant)):
        ax.barh(yi, v, color=BLUE if sig else MUTED, hatch=None if sig else "///", edgecolor=BLUE if not sig else None,
                lw=0, height=0.7)
        if sig:
            ax.text(v + (2 if v >= 0 else -2), yi, f"{v:+,.0f}", va="center", ha="left" if v >= 0 else "right",
                    fontsize=8, color=INK_2)
    ax.set_yticks(range(len(t)), y)
    ax.axvline(0, color=AXIS, lw=1)
    lim = t.sen_slope_per_decade.abs().max() * 1.25
    ax.set_xlim(-lim if t.sen_slope_per_decade.min() < 0 else 0, lim)
    ax.set_xlabel(f"Theil-Sen slope ({per_dec}), 2001-02 to 2024-25")
    sig = t[t.significant]
    ax.set_title(f"{label}: significant trend (Mann-Kendall p < 0.05) in {len(sig)} of {len(t)} governorates")
    from matplotlib.patches import Patch
    ax.legend(handles=[Patch(color=BLUE, label="significant"),
                       Patch(facecolor=MUTED, edgecolor=BLUE, hatch="///", label="not significant")],
              loc="lower right", frameon=False, fontsize=8)
    ax.grid(axis="y", visible=False)
    fig.savefig(FIG / f"trend_{metric}.png")
    plt.close(fig)


def fig_pds(df: pd.DataFrame, scale: int) -> None:
    fig, axes = plt.subplots(1, 3, figsize=(10, 2.8))
    for ax, s in zip(axes, PDS):
        a = pds_accuracy(df, s, scale)
        _, key, _, _, g_label, o_label = PDS[s]
        ys = list(range(len(a)))
        for yi, r in zip(ys, a.itertuples()):
            ax.plot([r.observed, r.guarantee], [yi, yi], color=AXIS, lw=2, zorder=1)
        ax.scatter(a.guarantee, ys, s=70, facecolor="white", edgecolor=INK_2, lw=1.5, zorder=2, label=g_label)
        ax.scatter(a.observed, ys, s=50, color=BLUE, edgecolor="white", lw=1.5, zorder=3, label=o_label)
        ax.set_xscale("log")
        ax.set_yticks(ys, [f"{key} = {p:g}" for p in a.param])
        ax.invert_yaxis()
        ax.set_title(PDS[s][0].split(":")[0], fontsize=10)
        ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.18), frameon=False, fontsize=7.5)
        ax.grid(axis="y", visible=False)
        lo, hi = min(a.observed.min(), a.guarantee.min()), max(a.observed.max(), a.guarantee.max())
        steps = (1,) if hi / lo > 30 else (1, 2, 5)
        ticks = [m * 10.0 ** e for e in range(-6, 7) for m in steps if lo / 1.5 <= m * 10.0 ** e <= hi * 1.5]
        ax.set_xticks(ticks)
        ax.xaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
        ax.xaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0, decimals=1) if s != "cms"
                                     else matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))
    fig.suptitle("Every measured error is within what the parameters promise (log scale)", x=0.01, ha="left",
                 fontweight="bold", fontsize=11)
    fig.tight_layout()
    fig.savefig(FIG / "pds_guarantee_vs_measured.png")
    plt.close(fig)


# ------------------------------------------------------------------ markdown ----------------
def md_table(df: pd.DataFrame) -> str:
    head = "| " + " | ".join(df.columns) + " |\n|" + "---|" * len(df.columns) + "\n"
    return head + "".join("| " + " | ".join(str(v) for v in r) + " |\n" for r in df.itertuples(index=False))


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--pds-scale", type=int, default=100)
    args = ap.parse_args()
    FIG.mkdir(parents=True, exist_ok=True)
    db = mongo_db()
    names = {d["gov_code"]: d["gov_name_en"] for d in db.stations.find({}, {"gov_code": 1, "gov_name_en": 1})}

    cell_hours = ds.dataset(BATCH / "b0_power_clean").count_rows()
    station_hours = ds.dataset(BATCH / "b1_station_hourly").count_rows()
    b1_bytes = sum(p.stat().st_size for p in (BATCH / "b1_station_hourly").rglob("*.parquet"))

    frost = frost_by_season()
    pick = frost.index[0]
    runner = frost.index[1]
    mon = monthly(pick)
    dry = dry_seasons(db, names)
    trends = trend_summary(db, names)
    pds = read_pds(db)

    fig_frost(frost, pick)
    fig_dry(db, names, dry.season.iloc[0])
    fig_trend(db, names, "season_rain_mm")
    fig_trend(db, names, "heat_hours")
    fig_pds(pds, args.pds_scale)

    top_f = frost.head(5).reset_index().rename(columns={"index": "season"})
    top_f.columns = ["Season", "Frost station-days (≥ 2 h)", "Severe (≤ −2 °C) station-days", "Stations with frost",
                     "Worst night", "Stations that night"]
    mon_t = mon[(mon.frost_days > 0) | (mon.heavy_rain_days > 0)].reset_index()
    mon_t["month"] = mon_t.month.astype(str)
    mon_t.columns = ["Month", "Frost station-days", "Severe station-days", "Heavy-rain station-days (≥ 20 mm)"]
    dry_t = dry.head(5).assign(median_pct=lambda d: d.median_pct.map("{:.0f}%".format),
                               driest_pct=lambda d: d.driest_pct.map("{:.0f}%".format))
    dry_t.columns = ["Season", "Governorates below p20", "Median governorate, % of normal", "Driest", "Driest, % of normal"]
    wet = dry.tail(1).iloc[0]
    tr_t = trends[["metric", "govs_sig", "up", "down", "stations_sig", "top"]].copy()
    tr_t["govs_sig"] = tr_t.govs_sig.astype(str) + " / " + trends.govs.astype(str)
    tr_t["stations_sig"] = tr_t.stations_sig.astype(str) + " / " + trends.stations.astype(str)
    tr_t.columns = ["Metric", "Governorates significant", "rising", "falling", "Stations significant",
                    "Strongest governorate (per decade)"]
    pds_rows = []
    for s in PDS:
        a = pds_accuracy(pds, s, args.pds_scale)
        r = a.iloc[(a.param - PDS[s][2]).abs().argmin()]
        pct = s != "cms"
        f = (lambda v: f"{v:.2%}") if pct else (lambda v: f"{v:,.1f}")
        pds_rows.append((PDS[s][0].split(":")[0], f"{PDS[s][1]} = {r.param:g}", f(r.guarantee), f(r.observed),
                         f"{int(a.within.sum())} / {len(a)}", fmt_bytes(r.mem_bytes_approx), fmt_bytes(r.mem_bytes_exact)))
    pds_t = pd.DataFrame(pds_rows, columns=["Structure", "Default parameter", "Promised", "Measured",
                                            "Parameters within promise", "Memory", "Exact memory"])
    rt = read_trends(db, "season_rain_mm")
    groups = rt.groupby(rt.sen_slope_per_decade.round(3)).scope_id.apply(list)
    same_rain = "; ".join(" = ".join(names.get(c, c) for c in g) + f" ({v:+,.0f} mm per decade)"
                          for v, g in groups.items() if len(g) > 1)
    rain = trends.set_index("metric").loc[TREND_METRICS["season_rain_mm"][0]]
    heat = trends.set_index("metric").loc[TREND_METRICS["heat_hours"][0]]
    pk = frost.loc[pick]
    s0, s1 = int(pick[:4]), int(pick[:4]) + 1
    official = official_replay(db, *OFFICIAL)

    md = f"""# Results (T36)

> Generated by `python scripts/results.py` from the batch output (`analytics/data_batch/`, MongoDB `mawsim`).
> Do not edit the numbers by hand; re-run the script. {"Section 6 is the official replay through Kafka and Q1–Q4." if official else "The official replay (section 6) has not been run yet."}

## 1. Scale of the batch run
| | Value |
|---|---|
| NASA POWER input | {cell_hours:,} cell-hours (8 cells, 2001-01-01 → 2026-12-03) |
| After B1 station expansion | **{station_hours:,} station-hours** (969 stations × lapse-rate `t2m_corr`), {b1_bytes / 1e9:.1f} GB Parquet |
| Full batch B0 → B5 | {batch_runtime()} on one laptop (Spark `local[*]`, 8 cores, driver 4 GB) |
| Written to MongoDB | {db.season_vs_normal.count_documents({}):,} `season_vs_normal`, {db.trends.count_documents({}):,} `trends`, {db.pds_metrics.count_documents({}):,} `pds_metrics` |

## 2. Which season to replay (recommendation)
Frost per season, from the batch (station-days with at least 2 frost hours, the same rule as the frost alert):

{md_table(top_f)}
![Frost by season](results/frost_by_season.png)

**{pick}** has the most frost: {pk.frost_days:,} station-days, {pk.frost_days / frost.loc[runner, 'frost_days']:.1f}× the
next season ({runner}), and {pk.severe_days:,} severe-frost station-days. The worst night is {pk.worst_night}, with frost at
{pk.worst_night_stations} of 969 stations. By month:

{md_table(mon_t)}
**Recommendation for the official replay:** `--start {s0}-12-01 --end {s1}-02-29`. That is 91 days × 24 h × 969
stations ≈ 2.1 M messages, about 18 minutes at 2,000 msg/s. It covers the cold wave and the heavy-rain days around it.
The January 2022 demo nights (`docs/DEMO.md`) stay as the short backup.

## 3. Season vs normal
Season rainfall against the median of 2001-02 to 2024-25 (driest complete seasons first):

{md_table(dry_t)}
The wettest complete season is {wet.season} ({wet.median_pct:.0f}% of normal for the median governorate).

![Season vs normal](results/season_vs_normal_{dry.season.iloc[0]}.png)

## 4. Trends 2001-02 → 2024-25 ({int(trends.n_seasons.max())} seasons)
Mann-Kendall test (p < 0.05) and Theil-Sen slope per decade, per governorate (mean of its stations) and per station:

{md_table(tr_t)}
- **Rainfall** has a significant trend in {rain.govs_sig} of 16 governorates ({rain.up} rising, {rain.down} falling).
  The rise comes from the wet seasons of 2018-19 to 2021-22, and 2024-25 was still the driest season of the record.
  NASA POWER rainfall is reanalysis (MERRA-2, 0.5°), so read it as a regional signal, not a gauge record.
  Rainfall comes from 8 POWER cells and the lapse-rate correction only changes temperature, so governorates in one
  cell share the same rain series and slope: {same_rain}.
- **Heat hours** (above 35 °C) rise significantly in {heat.govs_sig} of 16 governorates and at {heat.stations_sig} of
  969 stations. This is the clearest change in the record.
- Frost hours, longest dry spell and sowing-window opening show **no significant trend** anywhere.

![Rainfall trend](results/trend_season_rain_mm.png)
![Heat-hours trend](results/trend_heat_hours.png)

## 5. Probabilistic data structures (batch B5, {args.pds_scale}% scale)
{md_table(pds_t)}
Count-Min's ε·N is a hard bound. Bloom p and HLL rsd are expected values, so up to {RATE_TOLERANCE:.0%} above them
counts as sampling noise. The Bloom filter saves the most memory. HyperLogLog is larger than an exact set here
because there are only 969 distinct stations; it wins only when there are many distinct values.

![PDS](results/pds_guarantee_vs_measured.png)
"""
    if official is not None:
        md += official_section(official, names, frost)
    OUT_MD.write_text(md)
    print(f"wrote {OUT_MD.relative_to(ROOT)} and {len(list(FIG.glob('*.png')))} figures in {FIG.relative_to(ROOT)}/")


if __name__ == "__main__":
    main()
