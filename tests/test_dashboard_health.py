"""Pipeline health page shaping (T24): no MongoDB, no Streamlit."""
import re
import sys
from datetime import datetime, timedelta, timezone

import pandas as pd

from conftest import ROOT

sys.path.insert(0, str(ROOT / "dashboard"))
from data import (  # noqa: E402
    METRIC_NUMBERS, _metrics_match, break_gaps, component_color, component_dashes, component_role,
    component_status,
    dropped_title, duration_title, state_title, throughput_title,
)
from seed_dev_data import metrics_docs  # noqa: E402

NOW = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)


def frame(rows):
    df = pd.DataFrame(rows)
    df["ts"] = pd.to_datetime(df["ts"], utc=True)
    for c in METRIC_NUMBERS:
        df[c] = pd.to_numeric(df[c], errors="coerce") if c in df else float("nan")
    return df.sort_values("ts").reset_index(drop=True)


def test_colour_follows_role_not_rank():
    assert component_role("Q2-replay") == component_role("Q2-live") == "Q2"
    assert component_color("replay_producer") == component_color("live_producer") == "#257de0"
    assert component_color("Q1-replay") == "#f47230"
    assert component_color("forecast_producer") != component_color("live_producer")


def test_stream_filter():
    q = _metrics_match("replay")
    assert q["$or"][0] == {"component": {"$in": ["replay_producer"]}}
    rx = q["$or"][1]["component"]["$regex"]
    names = ["Q1-replay", "Q2-frost12h-replay", "Q4-hll-replay", "Q1-replay-counters", "Q2-live", "Q5-forecast"]
    assert [n for n in names if re.match(rx, n)] == ["Q1-replay", "Q2-frost12h-replay", "Q4-hll-replay"]
    assert "ts" not in q
    live = _metrics_match("live", since=NOW)
    assert live["$or"][0]["component"]["$in"] == ["live_producer", "forecast_producer"]
    assert live["ts"] == {"$gte": NOW}
    lrx = live["$or"][1]["component"]["$regex"]
    assert [n for n in names if re.match(lrx, n)] == ["Q2-live", "Q5-forecast"]


def test_dashes_per_job():
    d = component_dashes(["replay_producer", "Q1-replay", "Q2-frost12h-replay", "Q2-heat1d-replay",
                          "Q2-rain24h-replay", "Q4-hll-replay", "Q4-cms-replay"])
    assert d["Q1-replay"] == d["Q2-frost12h-replay"] == d["Q4-hll-replay"] == "solid"
    assert (d["Q2-heat1d-replay"], d["Q2-rain24h-replay"], d["Q4-cms-replay"]) == ("dash", "dot", "dash")


def test_status_running_paused_idle():
    m = frame([
        {"component": "replay_producer", "ts": NOW - timedelta(seconds=8), "input_rows_per_sec": 2000, "paused": False},
        {"component": "Q1-replay", "ts": NOW - timedelta(seconds=300), "input_rows_per_sec": 1990},
        {"component": "Q2-replay", "ts": NOW - timedelta(seconds=4), "input_rows_per_sec": 1980},
    ])
    st = component_status(m, NOW).set_index("component")
    assert list(st.index) == ["replay_producer", "Q1-replay", "Q2-replay"]   # fixed role order
    assert st.loc["replay_producer", "status"] == "running"
    assert st.loc["Q1-replay", "status"] == "idle"          # > 120 s without a micro-batch
    m.loc[m.component == "replay_producer", "paused"] = True
    assert component_status(m, NOW).set_index("component").loc["replay_producer", "status"] == "paused"


def test_break_gaps_splits_runs():
    ts = pd.Series(pd.to_datetime([NOW, NOW + timedelta(seconds=10), NOW + timedelta(seconds=20),
                                   NOW + timedelta(hours=2)], utc=True))
    xs, ys = break_gaps(ts, pd.Series([1.0, 2.0, 3.0, 4.0]))
    assert ys == [1.0, 2.0, 3.0, None, 4.0]
    assert len(xs) == 5


def test_titles_state_the_insight():
    m = frame(metrics_docs(NOW, minutes=5))
    assert throughput_title(m).startswith("Q1 keeps up: it reads ")
    assert duration_title(m).startswith("Q2-replay is the slowest query")
    assert "dropped the most" in dropped_title(m) or dropped_title(m) == "No row was dropped by the watermark"
    assert state_title(m).startswith("Q1-replay keeps the most state")
    prod_only = m[m.component == "replay_producer"]
    assert throughput_title(prod_only) == f"Replay producer sends {prod_only.input_rows_per_sec.tail(6).median():,.0f} msg/s (target 1,500)"
    slow = m.copy()
    slow.loc[slow.component == "Q1-replay", "input_rows_per_sec"] = 500.0
    assert throughput_title(slow).startswith("Q1 falls behind")


def test_no_drops_title():
    m = frame([{"component": "Q2-replay", "ts": NOW, "num_input_rows": 100, "num_rows_dropped_by_watermark": 0}])
    assert dropped_title(m) == "No row was dropped by the watermark"


def test_simulated_metrics_follow_contract_ids():
    docs = metrics_docs(NOW, minutes=1)
    assert all(d["_id"] == f"{d['component']}|{d['run_id']}|{d['batch_id']}" for d in docs)
    assert all(d["run_id"].startswith("dev-") for d in docs)
    assert {d["component"] for d in docs} == {"replay_producer", "Q1-replay", "Q2-replay", "Q3-replay", "Q4-replay"}


# ---------------------------------------------------------------- replay control
from data import confirm_status, control_command, producer_state  # noqa: E402
import pytest  # noqa: E402


def test_control_command_matches_contract():
    assert control_command("pause", now=NOW) == {"command": "pause", "rate": None, "to_ts": None,
                                                 "issued_ts": "2026-12-14T12:00:00Z"}
    assert control_command("set_rate", now=NOW, rate=5000)["rate"] == 5000
    j = control_command("jump", now=NOW, to_ts=pd.Timestamp("2022-01-17 18:00"))   # naive = UTC
    assert j["to_ts"] == "2022-01-17T18:00:00Z" and j["rate"] is None
    for bad in [dict(command="set_rate", rate=0), dict(command="set_rate", rate=10**6),
                dict(command="jump"), dict(command="stop")]:
        with pytest.raises(ValueError):
            control_command(bad.pop("command"), now=NOW, **bad)


def test_producer_state_and_confirmation():
    m = frame([{"component": "replay_producer", "ts": NOW - timedelta(seconds=5), "paused": True,
                "target_rate": 2000.0, "event_ts": "2022-01-17T18:00:00Z", "run_id": "r1",
                "replay_start": "2022-01-16T01:00:00Z", "replay_end": "2022-01-20T00:00:00Z"}])
    p = producer_state(m, NOW)
    assert p["running"] and p["paused"] and p["rate"] == 2000 and p["replay_end"] == "2022-01-20T00:00:00Z"
    assert producer_state(m, NOW + timedelta(minutes=5))["running"] is False
    assert producer_state(m.iloc[0:0], NOW) is None

    pause = {"cmd": control_command("pause", now=NOW - timedelta(seconds=8)), "at": NOW - timedelta(seconds=8)}
    assert confirm_status(pause, p, NOW)[0] == "ok"               # report after the command shows paused
    rate = {"cmd": control_command("set_rate", now=NOW, rate=5000), "at": NOW - timedelta(seconds=8)}
    assert confirm_status(rate, p, NOW)[0] == "wait"              # report still says 2000
    assert confirm_status(rate, p, NOW + timedelta(seconds=30))[0] == "fail"
    assert confirm_status(None, p, NOW) is None
