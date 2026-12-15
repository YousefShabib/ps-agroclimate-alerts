"""Replay producer helpers and message contract (no Kafka needed)."""
import math
from datetime import date

from conftest import ROOT
from producers.common import iso, load_contracts
from producers.replay_producer import clean, load_hours

SAMPLE = ROOT / "data" / "sample" / "power_hourly_sample.parquet"


def test_clean_turns_nan_into_none():
    assert clean(math.nan) is None
    assert clean(1.23456) == 1.23


def test_load_hours_range_is_end_of_hour():
    df = load_hours(date(2021, 12, 20), date(2021, 12, 20), SAMPLE)
    assert df.ts.nunique() == 24
    assert iso(df.ts.min().to_pydatetime()) == "2021-12-20T01:00:00Z"
    assert iso(df.ts.max().to_pydatetime()) == "2021-12-21T00:00:00Z"


def test_contract_field_order_is_what_the_producer_sends():
    schemas, thresholds = load_contracts()
    assert [f.name for f in schemas.READING_SCHEMA.fields] == [
        "schema_version", "event_id", "station_id", "ts", "interval_h", "t2m", "rh2m", "ws2m",
        "precip", "source", "ingest_ts", "inject"]
    assert thresholds["alerts"]["frost"]["min_hours"] == 2


# ---- T13: injection, control commands, metrics (no Kafka needed) -------------------------
from collections import Counter  # noqa: E402
from datetime import datetime, timedelta, timezone  # noqa: E402

from producers.replay_producer import (  # noqa: E402
    DUP_MAX_GAP, Injector, ReplayState, apply_command, metrics_doc,
)


def _stream(n_hours=48, n_stations=50):
    t0 = datetime(2022, 1, 16, 1, tzinfo=timezone.utc)
    for h in range(n_hours):
        hour = t0 + timedelta(hours=h)
        ts = iso(hour)
        yield hour, [{"event_id": f"S{s:04d}|{ts}", "station_id": f"S{s:04d}", "ts": ts,
                      "inject": None} for s in range(n_stations)]


def _run(inj):
    out = []
    for hour, msgs in _stream():
        for m in msgs:
            out += [(hour, x) for x in inj.offer(dict(m), hour)]
    out += [(None, x) for x in inj.drain()]
    return out


def test_no_injection_sends_everything_once_in_order():
    out = _run(Injector(seed=1))
    assert len(out) == 48 * 50
    assert all(x["inject"] is None for _, x in out)
    assert [x["ts"] for _, x in out] == sorted(x["ts"] for _, x in out)


def test_duplicates_have_same_event_id_and_counts_match_truth():
    inj = Injector(dup_rate=0.05, seed=7)
    out = _run(inj)
    ids = Counter(x["event_id"] for _, x in out)
    dups = [x for _, x in out if x["inject"] == "duplicate"]
    assert len(dups) == inj.counts["duplicate"] > 0
    assert len(out) == 48 * 50 + len(dups)
    assert len(ids) == 48 * 50                      # no event is lost
    assert all(ids[d["event_id"]] == 2 for d in dups)
    assert {e for e, kind, _ in inj.truth if kind == "duplicate"} == {d["event_id"] for d in dups}
    assert all(0 <= gap <= DUP_MAX_GAP for _, kind, gap in inj.truth if kind == "duplicate")
    assert 0.03 < inj.counts["duplicate"] / (48 * 50) < 0.07


def test_late_messages_arrive_after_at_least_one_event_hour():
    inj = Injector(late_rate=0.1, max_delay_h=6, seed=3)
    out = _run(inj)
    late = [(h, x) for h, x in out if x["inject"] == "late"]
    assert len(late) == inj.counts["late"] > 0
    assert len({x["event_id"] for _, x in out}) == 48 * 50 == len(out)   # late is not a copy
    for sent_hour, x in late:
        if sent_hour is not None:                   # None = released at the end of the replay
            lag_h = (sent_hour - datetime.fromisoformat(x["ts"].replace("Z", "+00:00"))).total_seconds() / 3600
            assert 1 <= lag_h <= 6 + 1
    assert all(1 <= d <= 6 for _, kind, d in inj.truth if kind == "late")


def test_injection_is_reproducible_with_a_seed():
    a, b = Injector(0.02, 0.05, 6, seed=42), Injector(0.02, 0.05, 6, seed=42)
    assert [x["event_id"] for _, x in _run(a)] == [x["event_id"] for _, x in _run(b)]


def test_control_commands():
    s = ReplayState(rate=2000, started=datetime(2026, 12, 7, tzinfo=timezone.utc))
    now = "2026-12-07T10:00:00Z"
    assert apply_command(s, {"command": "set_rate", "rate": 5000, "issued_ts": now}) == "rate -> 5000 msg/s"
    assert s.rate == 5000 and s.rate_changed
    apply_command(s, {"command": "pause", "issued_ts": now})
    assert s.paused
    apply_command(s, {"command": "resume", "issued_ts": now})
    assert not s.paused
    apply_command(s, {"command": "jump", "to_ts": "2022-01-17T18:00:00Z", "issued_ts": now})
    assert s.jump_to == datetime(2022, 1, 17, 18, tzinfo=timezone.utc)
    assert "stale" in apply_command(s, {"command": "pause", "issued_ts": "2026-12-06T10:00:00Z"})
    assert not s.paused
    assert "ignored" in apply_command(s, {"command": "explode", "issued_ts": now})
    assert "ignored" in apply_command(s, {"command": "set_rate", "rate": 0, "issued_ts": now})


def test_control_schema_matches_commands():
    schemas, _ = load_contracts()
    assert [f.name for f in schemas.CONTROL_SCHEMA.fields] == ["command", "rate", "to_ts", "issued_ts"]


def test_metrics_doc_follows_contract_id():
    inj = Injector(dup_rate=0.5, seed=1)
    _run(inj)
    d = metrics_doc("replay-x", 3, sent=100, sent_interval=40, interval_s=10, rate=2000,
                    event_ts="2022-01-17T18:00:00Z", paused=False, injector=inj)
    assert d["_id"] == "replay_producer|replay-x|3"
    assert d["replay_start"] is None
    d2 = metrics_doc("replay-x", 4, sent=100, sent_interval=40, interval_s=10, rate=2000, event_ts=None,
                     paused=True, injector=inj, replay_range=("2022-01-16T01:00:00Z", "2022-01-20T00:00:00Z"))
    assert (d2["replay_start"], d2["replay_end"], d2["paused"]) == ("2022-01-16T01:00:00Z", "2022-01-20T00:00:00Z", True)
    assert d["component"] == "replay_producer" and d["input_rows_per_sec"] == 4.0
    assert d["injected"]["duplicate"] == inj.counts["duplicate"]


def test_fresh_clone_falls_back_to_the_committed_sample(tmp_path):
    # no data/power/hourly (fresh clone): the smoke days 17-18 Jan 2022 come from the sample
    df = load_hours(date(2022, 1, 17), date(2022, 1, 18), None, power_dir=tmp_path)
    assert df.ts.nunique() == 48 and df.cell_id.nunique() == 8


def test_range_outside_the_sample_says_how_to_get_the_history(tmp_path):
    import pytest
    with pytest.raises(SystemExit, match="Google Drive"):
        load_hours(date(2007, 12, 1), date(2008, 2, 29), None, power_dir=tmp_path)
