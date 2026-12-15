"""Q5 pure-logic tests (no Spark)."""
from datetime import datetime, timedelta

from mawsim_streaming.config import thresholds
from mawsim_streaming.logic.forecast import forecast_alerts

TH = thresholds()
ISSUED = datetime(2026, 12, 5, 6, 0)
NOW = datetime(2026, 12, 5, 6, 5)


def frame(temps=None, precips=None, hours=48, station="S0001", issued=ISSUED):
    rows = []
    for i in range(hours):
        rows.append({"station_id": station, "gov_code": "PS0101", "issued_ts": issued,
                     "ts": issued + timedelta(hours=i + 1),
                     "t2m_corr": (temps or {}).get(i, 10.0), "precip": (precips or {}).get(i, 0.0)})
    return rows


def types(alerts):
    return sorted(a["type"] for a in alerts)


def test_no_alert_on_mild_forecast():
    assert forecast_alerts(frame(), TH, NOW) == []


def test_forecast_frost_needs_two_hours_below_zero():
    assert forecast_alerts(frame({20: -0.5}), TH, NOW) == []
    out = forecast_alerts(frame({20: -0.5, 21: -0.1}), TH, NOW)
    assert types(out) == ["forecast_frost"]
    a = out[0]
    assert a["stream"] == "forecast" and a["source_query"] == "Q5" and a["unit"] == "h"
    assert a["value"] == 2.0 and a["lead_h"] == 21
    assert a["alert_id"].startswith("forecast_frost|forecast|S0001|")


def test_forecast_severe_frost_any_hour_below_minus_two():
    out = forecast_alerts(frame({5: -2.5}), TH, NOW)
    assert types(out) == ["forecast_severe_frost"]
    assert out[0]["severity"] == "severe" and out[0]["unit"] == "degC" and out[0]["lead_h"] == 6
    assert forecast_alerts(frame({5: -2.0}), TH, NOW) == []


def test_forecast_heat_three_hours_in_a_local_day():
    hot = {i: 36.0 for i in range(6, 9)}
    assert types(forecast_alerts(frame(hot), TH, NOW)) == ["forecast_heat"]
    assert forecast_alerts(frame({6: 36.0, 7: 36.0}), TH, NOW) == []


def test_forecast_heavy_rain_20mm_in_24h():
    out = forecast_alerts(frame(precips={10: 12.0, 20: 8.0}), TH, NOW)
    assert types(out) == ["forecast_heavy_rain"] and out[0]["value"] == 20.0 and out[0]["unit"] == "mm"
    assert forecast_alerts(frame(precips={10: 12.0, 20: 7.9}), TH, NOW) == []


def test_only_newest_issue_is_used():
    old = frame({20: -3.0}, issued=ISSUED - timedelta(hours=1))
    new = frame(issued=ISSUED)
    assert forecast_alerts(old + new, TH, NOW) == []


def test_each_alert_type_can_fire_together():
    out = forecast_alerts(frame({5: -2.5, 6: -1.0, 30: 36.0, 31: 36.0, 32: 36.0}, {40: 25.0}), TH, NOW)
    assert types(out) == ["forecast_frost", "forecast_heat", "forecast_heavy_rain", "forecast_severe_frost"]

