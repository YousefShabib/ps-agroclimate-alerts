"""Q3 pure-logic tests (no Spark). Local day = UTC+2, a day closes when a later day's reading arrives."""
from datetime import date, datetime, timedelta

from mawsim_streaming.config import thresholds
from mawsim_streaming.logic.state import (StateConfig, close_day, new_state, process_rows,
                                          season_label, state_from_tuple, state_to_tuple)

CFG = StateConfig.from_thresholds(thresholds())


def day_rows(day0, ndays, rain_by_day):
    """24 hourly readings per local day, starting at local midnight of `day0`; rain falls at local hour 12."""
    start = datetime(day0.year, day0.month, day0.day) - timedelta(hours=2)
    return [(start + timedelta(days=d, hours=h), rain_by_day(d) if h == 12 else 0.0)
            for d in range(ndays) for h in range(24)]


def test_dry_spell_fires_on_day_10_and_not_on_day_9():
    st = new_state()
    alerts, _ = process_rows(st, day_rows(date(2021, 11, 1), 10, lambda d: 0.0), CFG)
    assert alerts == [] and st["dry_streak"] == 9
    more, _ = process_rows(st, day_rows(date(2021, 11, 11), 1, lambda d: 0.0), CFG)
    assert [a["type"] for a in more] == ["dry_spell"]
    assert more[0]["value"] == 10.0 and more[0]["unit"] == "days" and more[0]["severity"] == "warning"
    assert more[0]["window_start"] == "2021-10-31T22:00:00Z"
    again, _ = process_rows(st, day_rows(date(2021, 11, 12), 1, lambda d: 0.0), CFG)
    assert again == []


def test_rain_resets_the_streak():
    st = new_state()
    process_rows(st, day_rows(date(2021, 11, 1), 6, lambda d: 5.0 if d == 3 else 0.0), CFG)
    assert st["dry_streak"] == 1 and st["dry_start"] == "2021-11-05"


def test_dry_days_outside_wet_months_do_not_count():
    st = new_state()
    process_rows(st, day_rows(date(2021, 5, 10), 12, lambda d: 0.0), CFG)
    assert st["dry_streak"] == 0


def test_sowing_window_one_alert_not_repeated():
    st = new_state()
    first, _ = process_rows(st, day_rows(date(2021, 9, 10), 10, lambda d: 2.5), CFG)
    assert first == []
    second, _ = process_rows(st, day_rows(date(2021, 9, 20), 1, lambda d: 2.5), CFG)
    assert [a["type"] for a in second] == ["sowing_window_open"]
    assert second[0]["value"] == 25.0 and second[0]["severity"] == "info" and second[0]["unit"] == "mm"
    third, _ = process_rows(st, day_rows(date(2021, 9, 21), 3, lambda d: 2.5), CFG)
    assert third == []
    assert st["sowing_open_date"] == "2021-09-19"


def test_just_under_25mm_does_not_open():
    st = new_state()
    process_rows(st, day_rows(date(2021, 9, 10), 11, lambda d: 2.4), CFG)
    assert st["sowing_open_date"] is None


def test_new_season_resets_state():
    st = new_state()
    close_day(st, date(2021, 8, 31), 0.0, CFG)
    st["sowing_open_date"], st["season_rain"] = "2021-01-15", 400.0
    close_day(st, date(2021, 9, 1), 1.0, CFG)
    assert st["season"] == "2021-22" and st["sowing_open_date"] is None and st["season_rain"] == 1.0


def test_season_label():
    assert season_label(date(2021, 8, 31)) == "2020-21"
    assert season_label(date(2021, 9, 1)) == "2021-22"
    assert season_label(date(2022, 1, 5)) == "2021-22"


def test_late_reading_for_closed_day_is_dropped():
    st = new_state()
    process_rows(st, day_rows(date(2021, 11, 1), 3, lambda d: 0.0), CFG)
    _, late = process_rows(st, [(datetime(2021, 10, 31, 23, 0), 3.0)], CFG)
    assert late == 1


def test_state_tuple_roundtrip():
    st = new_state()
    process_rows(st, day_rows(date(2021, 11, 1), 4, lambda d: 1.5), CFG)
    back = state_from_tuple(state_to_tuple(st))
    assert back == st


