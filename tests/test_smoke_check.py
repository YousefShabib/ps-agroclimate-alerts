from datetime import date

import pytest

from smoke_check import evaluate, expected_messages


def test_expected_messages_counts_both_days():
    assert expected_messages(date(2022, 1, 17), date(2022, 1, 18)) == 969 * 48
    assert expected_messages(date(2022, 1, 16), date(2022, 1, 19)) == 93_024   # docs/DEMO.md


def _failed(rows):
    return [r[0] for r in rows if r[3] and not r[2]]


def test_streaming_passes_without_alerts_but_warns():
    rows = evaluate("streaming", {"readings_hourly": 46_000, "window_aggregates": 120, "alerts": 0},
                    expected=46_512, sent=46_512)
    assert _failed(rows) == []
    assert ("alerts in range", "0", False, False) in rows


def test_streaming_fails_when_nothing_reached_mongo():
    rows = evaluate("streaming", {}, expected=46_512, sent=46_512)
    assert _failed(rows) == ["readings_hourly in range", "window_aggregates in range"]


def test_fallback_and_short_producer_run():
    rows = evaluate("fallback", {"windows": 500, "frost_windows": 3}, expected=46_512, sent=40_000)
    assert _failed(rows) == ["producer messages sent"]
    rows = evaluate("fallback", {"windows": 500, "frost_windows": 0}, expected=46_512, sent=None)
    assert _failed(rows) == []


def test_unknown_mode():
    with pytest.raises(ValueError):
        evaluate("batch", {}, 1, None)


def test_reset_streaming_matches_only_one_stream_and_never_batch():
    import re

    from reset_streaming import NEVER, STREAM_COLLECTIONS, metrics_filter
    assert not NEVER & set(STREAM_COLLECTIONS)
    rx = metrics_filter("replay")["$or"][1]["component"]["$regex"]
    names = ["Q1-replay", "Q1-replay-counters", "Q2-frost12h-replay", "Q4-cms-replay", "Q1-live", "Q5-forecast"]
    assert [n for n in names if re.match(rx, n)] == names[:4]
    lrx = metrics_filter("live")["$or"][1]["component"]["$regex"]
    assert [n for n in names if re.match(lrx, n)] == ["Q1-live", "Q5-forecast"]
