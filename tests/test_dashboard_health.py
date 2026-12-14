"""Pipeline health page shaping (T24): no MongoDB, no Streamlit."""
import sys
from datetime import datetime, timedelta, timezone

import pandas as pd

from conftest import ROOT

sys.path.insert(0, str(ROOT / "dashboard"))
from data import (  # noqa: E402
    METRIC_NUMBERS, _metrics_match, break_gaps, component_color, component_role, component_status,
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
    assert q["$or"][1]["component"]["$regex"] == r"^Q\d+-replay$"
    assert "ts" not in q
    live = _metrics_match("live", since=NOW)
    assert live["$or"][0]["component"]["$in"] == ["live_producer", "forecast_producer"]
    assert live["ts"] == {"$gte": NOW}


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
