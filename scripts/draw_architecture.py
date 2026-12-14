"""Draw the pipeline architecture (T36) -> docs/architecture.png and docs/architecture.svg.

Same content as the mermaid diagram in docs/ARCHITECTURE.md §1, laid out left to right in lanes:
sources -> producers -> Kafka -> Spark Structured Streaming -> MongoDB -> dashboard, with the Spark SQL
batch jobs and the PDS package below. Box accents show the owner (Yousef, Ansam, Beesan).

Run:  python scripts/draw_architecture.py
"""
from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyBboxPatch, Rectangle  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs"

INK, INK_2, LINE, LANE = "#191919", "#666666", "#8a8a8a", "#f6f6f6"
OWNER = {"Yousef": "#257de0", "Ansam": "#f47230", "Beesan": "#00b894"}
INFRA = "#9c9c9c"
W, H = 21.0, 11.2

fig = plt.figure(figsize=(W, H), dpi=100)
ax = fig.add_axes([0, 0, 1, 1])
ax.set_xlim(0, W)
ax.set_ylim(0, H)
ax.axis("off")


def lane(x0: float, x1: float, title: str, sub: str = "") -> None:
    ax.add_patch(Rectangle((x0, 0.5), x1 - x0, 9.25, facecolor=LANE, edgecolor="none", zorder=0))
    ax.text((x0 + x1) / 2, 9.5, title, ha="center", va="center", fontsize=12.5, weight="bold", color=INK)
    if sub:
        ax.text((x0 + x1) / 2, 9.15, sub, ha="center", va="center", fontsize=10, color=INK_2)


def box(x: float, y: float, w: float, h: float, title: str, body: str = "", accent: str = INFRA,
        topic: bool = False, fs: float = 11) -> dict:
    """Centered box. Kafka topics are pills; others have an owner accent bar on the left."""
    style = "round,pad=0,rounding_size=%s" % (h / 2 if topic else 0.12)
    ax.add_patch(FancyBboxPatch((x - w / 2, y - h / 2), w, h, boxstyle=style, facecolor="white",
                                edgecolor=accent if topic else "#c2c2c2", linewidth=1.4 if topic else 1.0,
                                zorder=3))
    if not topic:
        ax.add_patch(Rectangle((x - w / 2, y - h / 2 + 0.06), 0.09, h - 0.12, facecolor=accent,
                               edgecolor="none", zorder=4))
    if body and h > 2.5:
        ax.text(x + 0.04, y + h / 2 - 0.35, title, ha="center", va="center", fontsize=fs, weight="bold",
                color=INK, zorder=5)
        ax.text(x + 0.04, y + h / 2 - 0.65, body, ha="center", va="top", fontsize=fs - 1.5, color=INK_2,
                zorder=5, linespacing=1.5, family="monospace")
    elif body:
        ax.text(x + 0.04, y + 0.17 * min(h, 1.4), title, ha="center", va="center", fontsize=fs,
                weight="bold", color=INK, zorder=5)
        ax.text(x + 0.04, y - 0.22 * min(h, 1.4), body, ha="center", va="center", fontsize=fs - 2,
                color=INK_2, zorder=5, linespacing=1.35)
    else:
        ax.text(x, y, title, ha="center", va="center", fontsize=fs - (1 if topic else 0),
                weight="bold" if not topic else "normal", color=INK, zorder=5,
                family="monospace" if topic else None)
    return {"x": x, "y": y, "w": w, "h": h}


def L(b): return (b["x"] - b["w"] / 2, b["y"])
def R(b): return (b["x"] + b["w"] / 2, b["y"])
def T(b): return (b["x"], b["y"] + b["h"] / 2)
def B(b): return (b["x"], b["y"] - b["h"] / 2)


def route(*pts, dashed: bool = False, color: str = LINE, label: str = "", label_at: int = 0) -> None:
    """Polyline through pts with an arrowhead on the last segment."""
    xs, ys = zip(*pts)
    ls = (0, (4, 3)) if dashed else "-"
    ax.plot(xs[:-1] + (xs[-1],), ys[:-1] + (ys[-1],), color=color, lw=1.4, ls=ls, zorder=2,
            solid_capstyle="round")
    ax.annotate("", xy=pts[-1], xytext=pts[-2], zorder=2,
                arrowprops=dict(arrowstyle="-|>,head_length=0.6,head_width=0.3", color=color, lw=1.4,
                                shrinkA=0, shrinkB=0, linestyle=ls))
    if label:
        (x0, y0), (x1, y1) = pts[label_at], pts[label_at + 1]
        ax.text((x0 + x1) / 2, (y0 + y1) / 2 + 0.16, label, ha="center", va="bottom", fontsize=9,
                color=INK_2, zorder=6, bbox=dict(facecolor="white", edgecolor="none", pad=1.0, alpha=0.9))


# ------------------------------------------------------------------ lanes -------------------
ax.text(0.45, 10.75, "Palestine Agro-Climate Alerts: streaming architecture", fontsize=19, weight="bold",
        color=INK, va="center")
ax.text(0.45, 10.3, "969 virtual stations · two independent streams (replay = NASA POWER history, "
        "live = Open-Meteo); every Spark query runs once per stream with its own checkpoint and watermark",
        fontsize=11, color=INK_2, va="center")
lane(0.3, 2.7, "Sources")
lane(2.95, 5.35, "Producers", "Python")
lane(5.6, 7.5, "Kafka", "raw topics")
lane(7.75, 15.15, "Spark Structured Streaming", "PySpark 3.5 · local[*]")
lane(15.4, 18.0, "MongoDB 7", "database mawsim")
lane(18.25, 20.7, "Dashboard", "Streamlit")

# ------------------------------------------------------------------ nodes -------------------
power = box(1.5, 7.9, 2.1, 1.25, "NASA POWER", "hourly Parquet\n2001 → 2026, 8 cells", OWNER["Yousef"])
om = box(1.5, 5.3, 2.1, 1.25, "Open-Meteo", "current + 48 h\nforecast API", OWNER["Yousef"])

rp = box(4.15, 7.9, 2.15, 1.45, "replay_producer", "rate limit, late +\nduplicate injection", OWNER["Yousef"])
lp = box(4.15, 5.75, 2.15, 1.0, "live_producer", "every 15 min", OWNER["Yousef"])
fp = box(4.15, 4.45, 2.15, 1.0, "forecast_producer", "every 60 min", OWNER["Yousef"])

t_h = box(6.55, 7.9, 1.75, 0.5, "weather.hourly", topic=True, accent=INFRA)
t_n = box(6.55, 5.75, 1.75, 0.5, "weather.now", topic=True, accent=INFRA)
t_f = box(6.55, 4.45, 1.75, 0.5, "weather.forecast", topic=True, accent=INFRA)

q1 = box(9.0, 6.85, 2.2, 2.0, "Q1 clean", "parse + validate\nBloom dedup (event_id)\njoin stations\nlapse-rate t2m_corr",
         OWNER["Ansam"])
t_cr = box(11.3, 7.55, 2.05, 0.5, "weather.clean.replay", topic=True, accent=INFRA, fs=10.5)
t_cl = box(11.3, 6.15, 2.05, 0.5, "weather.clean.live", topic=True, accent=INFRA, fs=10.5)
q2 = box(13.85, 7.8, 2.3, 1.15, "Q2 windows", "6 h watermark · frost 12 h,\nheat 1 day, rain 24 h", OWNER["Ansam"])
q3 = box(13.85, 6.6, 2.3, 1.0, "Q3 station state", "dry spell, sowing window", OWNER["Ansam"])
q4 = box(13.85, 5.4, 2.3, 1.0, "Q4 governorates", "HLL stations, CMS top-10", OWNER["Ansam"])
q5 = box(13.85, 4.2, 2.3, 0.95, "Q5 forecast alerts", "same rules, lead_h", OWNER["Ansam"])

alerts_t = box(16.7, 8.75, 1.6, 0.5, "alerts", topic=True, accent=INFRA)
ax.text(17.6, 8.75, "from Q2, Q3, Q5", fontsize=9, color=INK_2, va="center")
mongo = box(16.7, 5.7, 2.4, 4.8, "MongoDB", "readings_hourly\nwindow_aggregates\nalerts\nstation_state\n"
            "governorate_windows\nseason_vs_normal\ntrends\npds_metrics\npipeline_metrics\nstations", INFRA)
dash = box(19.45, 5.7, 2.1, 2.1, "Dashboard", "alerts map + feed\npipeline health\nreplay control\n"
           "(T24: more pages)", OWNER["Yousef"])

batch = box(11.35, 1.75, 7.2, 1.3, "Spark SQL batch",
            "B0 clean · B1 station expansion (~210 M rows) · B2 seasons · B3 season vs normal\n"
            "B4 trends (Mann-Kendall, Theil-Sen) · B5 PDS exact vs approximate", OWNER["Beesan"])
pds = box(10.75, 3.6, 2.9, 1.0, "mawsim_pds", "Bloom · Count-Min + Top-K · HLL\nused by Q1, Q4 and B5",
          OWNER["Beesan"], fs=10.5)

# ------------------------------------------------------------------ edges -------------------
route(R(power), L(rp))
route(R(om), (2.85, 5.3), (2.85, 5.75), L(lp))
route((2.85, 5.3), (2.85, 4.45), L(fp))
route(R(rp), L(t_h))
route(R(lp), L(t_n))
route(R(fp), L(t_f))

route(R(t_h), (7.65, 7.9), (7.65, 7.3), (q1["x"] - q1["w"] / 2, 7.3))
route(R(t_n), (7.65, 5.75), (7.65, 6.4), (q1["x"] - q1["w"] / 2, 6.4))
ax.text(6.55, 7.5, "replay stream", fontsize=9, color=INK_2, ha="center", va="center")
ax.text(6.55, 5.35, "live stream", fontsize=9, color=INK_2, ha="center", va="center")
ax.text(6.55, 4.05, "forecast stream", fontsize=9, color=INK_2, ha="center", va="center")
route((q1["x"] + q1["w"] / 2, 7.55), L(t_cr))
route((q1["x"] + q1["w"] / 2, 6.15), L(t_cl))
BUS = 12.55                     # one bus: both clean topics feed Q2-Q4 (one instance per stream)
ax.plot([R(t_cr)[0], BUS], [7.55, 7.55], color=LINE, lw=1.4, zorder=2)
ax.plot([R(t_cl)[0], BUS], [6.15, 6.15], color=LINE, lw=1.4, zorder=2)
ax.plot([BUS, BUS], [q4["y"], q2["y"]], color=LINE, lw=1.4, zorder=2)
for q in (q2, q3, q4):
    route((BUS, q["y"]), (BUS, q["y"]), L(q))
route(R(t_f), (12.45, 4.45), (12.45, q5["y"]), L(q5))

# streaming outputs: alerts topic + MongoDB
route((R(q2)[0], 8.1), (15.2, 8.1), (15.2, 8.75), L(alerts_t))
for q in (q2, q3, q4, q5):
    y = q["y"] - (0.2 if q is q2 else 0)
    route((R(q)[0], y), (mongo["x"] - mongo["w"] / 2, y))
route(B(q1), (q1["x"], 2.75), (15.25, 2.75), (15.25, 3.6), (mongo["x"] - mongo["w"] / 2, 3.6))
ax.text(14.0, 2.82, "readings_hourly", fontsize=9, color=INK_2, va="bottom", ha="center")

# history batch and PDS
route(L(power), (0.5, 7.9), (0.5, 1.75), L(batch), label="NASA POWER history → batch", label_at=2)
route(R(batch), (mongo["x"], 1.75), B(mongo))
route(T(pds), (pds["x"], 5.3), (q1["x"] + 0.6, 5.3), (q1["x"] + 0.6, q1["y"] - q1["h"] / 2),
      dashed=True, color=OWNER["Beesan"])

# dashboard reads MongoDB, writes replay commands
route(R(mongo), L(dash), label="reads", label_at=0)
route((20.3, dash["y"] + dash["h"] / 2), (20.3, 9.9), (5.0, 9.9), (5.0, rp["y"] + rp["h"] / 2),
      color=OWNER["Yousef"])
ax.text(11.35, 9.9, " control.replay   pause · resume · set rate · jump ", fontsize=10, color=INK, ha="center",
        va="center", zorder=6, family="monospace",
        bbox=dict(boxstyle="round,pad=0.35,rounding_size=0.25", facecolor="white", edgecolor=INFRA, lw=1.4))

# ------------------------------------------------------------------ legend ------------------
lx, ly = 0.45, 0.2
ax.text(lx, ly, "Owner:", fontsize=10.5, color=INK, va="center", weight="bold")
x = lx + 0.85
for name, col in OWNER.items():
    ax.add_patch(Rectangle((x, ly - 0.13), 0.09, 0.26, facecolor=col, edgecolor="none"))
    ax.text(x + 0.2, ly, {"Yousef": "Yousef: data, producers, dashboard, integration",
                          "Ansam": "Ansam: streaming queries Q1–Q5",
                          "Beesan": "Beesan: PDS + Spark SQL batch"}[name],
            fontsize=10.5, color=INK, va="center")
    x += {"Yousef": 4.6, "Ansam": 3.2, "Beesan": 3.4}[name]
ax.add_patch(FancyBboxPatch((x, ly - 0.15), 0.6, 0.3, boxstyle="round,pad=0,rounding_size=0.15",
                            facecolor="white", edgecolor=INFRA, lw=1.4))
ax.text(x + 0.75, ly, "Kafka topic", fontsize=10.5, color=INK, va="center")
x += 2.1
ax.plot([x, x + 0.6], [ly, ly], color=OWNER["Beesan"], lw=1.4, ls=(0, (4, 3)))
ax.text(x + 0.75, ly, "library call (not a data flow)", fontsize=10.5, color=INK, va="center")

OUT.mkdir(exist_ok=True)
fig.savefig(OUT / "architecture.png", dpi=150, facecolor="white")
fig.savefig(OUT / "architecture.svg", facecolor="white")
print("wrote", OUT / "architecture.png", "and", OUT / "architecture.svg")
