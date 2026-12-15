"""Pipeline health page (T24): producer and Spark query metrics from MongoDB `pipeline_metrics`.

Producers write one row every 10 s (replay) or per poll (live, forecast); each Spark query writes one
row per micro-batch (docs/CONTRACTS.md §4). Every chart has one y-axis, a title that states the
insight, a fixed colour per component, hover read-outs, and the raw rows are in a table below.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from data import (
    RATE_LIMITS, break_gaps, component_color, component_dashes, component_status, confirm_status, control_command,
    dropped_title, duration_title, is_query, producer_state, read_metrics, rows_per_sec, send_control,
    state_title, throughput_title,
)
from shared import auto_refresh, db_name, get_db, stream

# chart inks per theme (dataviz reference palette): surface, secondary text, gridline, axis
INK = {False: ("#ffffff", "#666666", "#e7e7e7", "#c2c2c2"), True: ("#191919", "#9c9c9c", "#303030", "#474747")}
STATUS = {  # reserved status colours, always with an icon and a label
    "running": ("#0aac23", "●", "Running"),
    "paused": ("#fbb315", "❚❚", "Paused"),
    "idle": ("#f18a59", "◌", "No recent report"),
}
WINDOWS = {"15 min": 15, "1 hour": 60, "6 hours": 360, "24 hours": 1440, "All": None}

db = get_db()
s = stream()
DARK = getattr(st.context.theme, "type", "light") == "dark"
SURFACE, TEXT_2, GRID, AXIS = INK[DARK]

st.title("Pipeline health")
st.caption(f"Stream **{s}** · producers report every 10 s, each Spark query once per micro-batch "
           "(MongoDB `pipeline_metrics`)")
if db_name() == "mawsim_dev":
    st.warning("Simulated metrics: database `mawsim_dev` holds development data written by "
               "`dashboard/seed_dev_data.py`, not a real pipeline run.", icon=":material/science:")

window = st.segmented_control("Time range", list(WINDOWS), default="1 hour") or "1 hour"


def ago(seconds: float) -> str:
    if seconds < 90:
        return f"{seconds:.0f} s ago"
    if seconds < 90 * 60:
        return f"{seconds / 60:.0f} min ago"
    if seconds < 48 * 3600:
        return f"{seconds / 3600:.1f} h ago"
    return f"{seconds / 86400:.0f} days ago"


SMOOTH = 6   # reports in the rolling median of the rate and duration lines


def line_chart(m: pd.DataFrame, y: pd.Series, title: str, y_title: str, *, cumulative: bool = False,
               smooth: bool = False, fmt: str = ",.0f") -> None:
    """One line per component on one y-axis; direct end labels when there are at most 4 lines.
    smooth = rolling median of the last SMOOTH reports, so 4-5 noisy series stay readable."""
    st.markdown(f"**{title}**")
    comps = list(dict.fromkeys(m.component))
    dashes = component_dashes(comps)
    fig = go.Figure()
    ends = []
    for c in comps:
        g = m[m.component == c]
        yy = y[g.index]
        if yy.notna().sum() == 0:
            continue
        if cumulative:
            yy = yy.fillna(0).cumsum()
        elif smooth:
            yy = yy.rolling(SMOOTH, min_periods=1).median()
        xs, ys = break_gaps(g.ts, yy)
        fig.add_scatter(x=xs, y=ys, name=c, mode="lines", connectgaps=False,
                        line=dict(color=component_color(c, DARK), width=2, dash=dashes[c]),
                        hovertemplate=f"%{{y:{fmt}}}<extra>{c}</extra>")
        ends.append((g.ts.iloc[-1], yy.iloc[-1], c))
    if not fig.data:
        st.info("No data for this chart yet.")
        return
    if len(fig.data) <= 4:
        # spread end labels that would overlap (at least 8 % of the y range apart)
        top = max((max(v for v in t.y if v is not None) for t in fig.data), default=1) or 1
        placed: list[float] = []
        for x, yv, c in sorted(ends, key=lambda e: e[1]):
            ly = yv if not placed else max(yv, placed[-1] + 0.08 * top)
            placed.append(ly)
            fig.add_annotation(x=x, y=ly, text=c, showarrow=False, xanchor="left", xshift=6,
                               font=dict(color=TEXT_2, size=11))
    fig.update_layout(height=300, margin=dict(l=10, r=90 if len(fig.data) <= 4 else 10, t=36, b=10),
                      hovermode="x unified", plot_bgcolor=SURFACE, paper_bgcolor=SURFACE,
                      font=dict(color=TEXT_2), hoverlabel=dict(bgcolor=SURFACE, font=dict(color=TEXT_2)),
                      legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, font=dict(color=TEXT_2)),
                      xaxis=dict(showgrid=False, linecolor=AXIS, title=None, automargin=True),
                      yaxis=dict(title=dict(text=y_title, standoff=10), gridcolor=GRID, zeroline=True,
                                 zerolinecolor=AXIS, rangemode="tozero", automargin=True, tickformat=",~s"))
    st.plotly_chart(fig, use_container_width=True, theme=None)
    if smooth:
        st.caption(f"Lines show the rolling median of the last {SMOOTH} reports; the table view has every row.")


@st.fragment(run_every=auto_refresh())
def health(stream_name: str, minutes: int | None) -> None:
    now = datetime.now(timezone.utc)
    since = now - timedelta(minutes=minutes) if minutes else None
    m = read_metrics(db, stream_name, since)
    if m.empty:
        st.info(f"No `pipeline_metrics` rows for the {stream_name} stream in this time range. "
                "Start a producer (`./scripts/run_all.sh`) or choose a longer range.")
        return

    # ---- status per component
    status = component_status(m, now)
    cols = st.columns(min(len(status), 6))
    for col, r in zip(cols * 2, status.itertuples()):
        color, icon, label = STATUS[r.status]
        unit = "msg/s" if not is_query(r.component) else "rows/s"
        with col.container(border=True):
            st.markdown(f"<span style='color:{component_color(r.component, DARK)}'>■</span> "
                        f"**{r.component}**<br/>"
                        f"<span style='color:{color}'>{icon}</span> {label}<br/>"
                        f"<span style='color:{TEXT_2};font-size:0.85em'>{r.rate:,.0f} {unit} · "
                        f"{ago(r.age_s)}</span>", unsafe_allow_html=True)

    # ---- headline numbers
    rate = rows_per_sec(m)
    prod = m[~m.component.map(is_query)]
    queries = m[m.component.map(is_query)]
    k1, k2, k3, k4 = st.columns(4)
    if not prod.empty:
        last = prod.iloc[-1]
        tgt = last.get("target_rate")
        k1.metric("Producer rate (last report)", f"{rate[prod.index[-1]]:,.0f} msg/s",
                  help=None if pd.isna(tgt) else f"Target {tgt:,.0f} msg/s")
        ev = last.get("event_ts")
        if isinstance(ev, str) and ev:
            k2.metric("Replay has reached (event time)", pd.Timestamp(ev).strftime("%d %b %Y %H:%M"))
        else:
            k2.metric("Messages in this range", f"{int(prod.num_input_rows.fillna(0).sum()):,}")
    else:
        k1.metric("Producer rate (last report)", "—")
        k2.metric("Messages in this range", "—")
    if "batch_duration_ms" in queries and queries.batch_duration_ms.notna().any():
        k3.metric("Median micro-batch (all queries)", f"{queries.batch_duration_ms.median():,.0f} ms")
    else:
        k3.metric("Median micro-batch (all queries)", "—")
    if "num_rows_dropped_by_watermark" in queries and queries.num_rows_dropped_by_watermark.notna().any():
        k4.metric("Late rows dropped by the watermark",
                  f"{int(queries.num_rows_dropped_by_watermark.sum()):,}")
    else:
        k4.metric("Late rows dropped by the watermark", "—")

    # ---- charts (one y-axis each)
    left, right = st.columns(2)
    with left:
        line_chart(m, rate, throughput_title(m), "rows per second", smooth=True)
    if queries.empty:
        with right:
            st.markdown("**Spark queries**")
            st.info("No Spark query metrics yet: Q1–Q4 (`streaming/`) write one row per micro-batch "
                    "when they run.")
    else:
        with right:
            line_chart(queries, queries.batch_duration_ms.astype(float), duration_title(queries),
                       "ms per micro-batch", smooth=True)
        left, right = st.columns(2)
        with left:
            line_chart(queries, queries.num_rows_dropped_by_watermark.astype(float), dropped_title(queries),
                       "rows dropped (cumulative)", cumulative=True)
        with right:
            line_chart(queries, queries.state_rows.astype(float), state_title(queries), "rows in state")

    with st.expander(f"Table view: {len(m):,} metric rows"):
        show = m.assign(rows_per_sec=rate.round(1)).sort_values("ts", ascending=False)
        keep = [c for c in ["ts", "component", "batch_id", "rows_per_sec", "num_input_rows",
                            "batch_duration_ms", "num_rows_dropped_by_watermark", "state_rows",
                            "watermark", "target_rate", "event_ts", "paused"] if c in show]
        st.dataframe(show[keep], hide_index=True, height=320,
                     column_config={"ts": st.column_config.DatetimeColumn("Reported (UTC)",
                                                                          format="DD MMM HH:mm:ss")})


# ------------------------------------------------------------------ replay control ---------
def send(cmd_name: str, **kw) -> None:
    now = datetime.now(timezone.utc)
    try:
        cmd = control_command(cmd_name, now=now, **kw)
        send_control(cmd)
    except (ValueError, RuntimeError) as e:
        st.session_state["control_error"] = str(e)
        return
    st.session_state.pop("control_error", None)
    st.session_state["control_sent"] = {"cmd": cmd, "at": now}


@st.fragment(run_every=auto_refresh())
def control_panel() -> None:
    now = datetime.now(timezone.utc)
    p = producer_state(read_metrics(db, "replay", now - timedelta(hours=6)), now)
    with st.container(border=True):
        st.markdown("**Replay control** · commands go to the Kafka topic `control.replay`; "
                    "the replay producer applies them within a second")
        if p is None or not p["running"]:
            st.info("No replay producer is running (no report in the last 60 s). Start one, for example "
                    "`python producers/replay_producer.py --start 2022-01-16 --end 2022-01-19 --rate 2000`.")
            return
        state = "Paused" if p["paused"] else "Running"
        icon = STATUS["paused" if p["paused"] else "running"]
        ev = pd.Timestamp(p["event_ts"]).strftime("%d %b %Y %H:%M") if p["event_ts"] else "—"
        rate = f"{p['rate']:,.0f} msg/s" if p["rate"] else "—"
        st.markdown(f"<span style='color:{icon[0]}'>{icon[1]}</span> **{state}** · target {rate} · "
                    f"event time {ev} UTC · run `{p['run_id']}`", unsafe_allow_html=True)

        c1, c2, c3 = st.columns([1.2, 2, 3], vertical_alignment="bottom")
        with c1:
            if p["paused"]:
                st.button("Resume", icon=":material/play_arrow:", on_click=send, args=("resume",),
                          use_container_width=True, type="primary")
            else:
                st.button("Pause", icon=":material/pause:", on_click=send, args=("pause",),
                          use_container_width=True)
        with c2:
            a, b = st.columns([3, 2], vertical_alignment="bottom")
            a.number_input("Rate (msg/s)", min_value=RATE_LIMITS[0], max_value=RATE_LIMITS[1],
                                      value=int(p["rate"] or 2000), step=500, key="ctl_rate")
            b.button("Set rate", on_click=lambda: send("set_rate", rate=st.session_state["ctl_rate"]),
                     use_container_width=True)
        with c3:
            lo = pd.Timestamp(p["replay_start"]) if p["replay_start"] else None
            hi = pd.Timestamp(p["replay_end"]) if p["replay_end"] else None
            cur = pd.Timestamp(p["event_ts"]) if p["event_ts"] else (lo or pd.Timestamp("2022-01-16", tz="UTC"))
            a, b, c = st.columns([2, 1.3, 1.4], vertical_alignment="bottom")
            a.date_input("Jump to day (UTC)", value=cur.date(), key="ctl_day",
                               min_value=lo.date() if lo is not None else None,
                               max_value=hi.date() if hi is not None else None)
            b.selectbox("Hour", list(range(24)), index=cur.hour, key="ctl_hour",
                               format_func=lambda h: f"{h:02d}:00")
            c.button("Jump", icon=":material/fast_forward:", use_container_width=True,
                     on_click=lambda: send("jump", to_ts=pd.Timestamp(st.session_state["ctl_day"]).tz_localize("UTC")
                                           + pd.Timedelta(hours=st.session_state["ctl_hour"])))
        if lo is not None and hi is not None:
            st.caption(f"This run replays {lo:%d %b %Y %H:%M} → {hi:%d %b %Y %H:%M} UTC. "
                       "Jumping back replays hours again; MongoDB upserts keep the results the same.")
        if err := st.session_state.get("control_error"):
            st.error(err, icon=":material/error:")
        res = confirm_status(st.session_state.get("control_sent"), p, now)
        if res:
            level, text = res
            {"ok": st.success, "wait": st.info, "fail": st.warning}[level](text)


if s == "replay":
    control_panel()
health(s, WINDOWS[window])
