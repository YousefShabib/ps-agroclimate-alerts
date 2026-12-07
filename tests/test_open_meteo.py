"""Live and forecast message building from a fake Open-Meteo response (no network, no Kafka)."""
import math
from datetime import datetime, timezone

import pandas as pd

from producers.common import load_contracts
from producers.open_meteo import (
    WS10_TO_WS2, base_params, forecast_messages, issued_hour, load_cells, now_messages,
)
from conftest import ROOT

CELLS = pd.DataFrame({"cell_id": ["c_a", "c_b"], "cell_lat": [32.0, 31.5],
                      "cell_lon": [35.0, 35.0], "cell_elev_m": [280.5, 342.96]})
BY_CELL = {"c_a": ["S0001", "S0002"], "c_b": ["S0003"]}
NOW = [{"current": {"time": "2026-12-07T14:15", "interval": 900, "temperature_2m": -0.4,
                    "relative_humidity_2m": 91, "wind_speed_10m": 2.0, "precipitation": 0.2}},
       {"current": {"time": "2026-12-07T14:15", "interval": 900, "temperature_2m": 3.1,
                    "relative_humidity_2m": 80, "wind_speed_10m": None, "precipitation": 0.0}}]


def _hourly(t0_hour: int, n: int):
    times = [f"2026-12-07T{h:02d}:00" for h in range(t0_hour, t0_hour + n)]
    return {"hourly": {"time": times, "temperature_2m": [1.0] * n, "relative_humidity_2m": [70] * n,
                       "wind_speed_10m": [3.0] * n, "precipitation": [0.0] * n}}


def test_ws_factor_is_fao56_eq47():
    assert math.isclose(WS10_TO_WS2, 4.87 / math.log(67.8 * 10 - 5.42), abs_tol=5e-4)


def test_now_messages_fan_out_and_follow_reading_contract():
    schemas, _ = load_contracts()
    msgs = now_messages(NOW, CELLS, BY_CELL, "2026-12-07T14:20:01.000Z", schemas.SCHEMA_VERSION)
    assert [m["station_id"] for m in msgs] == ["S0001", "S0002", "S0003"]
    m = msgs[0]
    assert list(m) == [f.name for f in schemas.READING_SCHEMA.fields]
    assert m["ts"] == "2026-12-07T14:15:00Z" and m["event_id"] == "S0001|2026-12-07T14:15:00Z"
    assert m["interval_h"] == 0.25 and m["source"] == "open-meteo-now" and m["inject"] is None
    assert m["ws2m"] == round(2.0 * WS10_TO_WS2, 2) and m["t2m"] == -0.4
    assert msgs[2]["ws2m"] is None                     # missing stays null, never filled


def test_same_current_time_gives_same_event_id():
    a = now_messages(NOW, CELLS, BY_CELL, "2026-12-07T14:20:00.000Z")
    b = now_messages(NOW, CELLS, BY_CELL, "2026-12-07T14:35:00.000Z")
    assert [m["event_id"] for m in a] == [m["event_id"] for m in b]


def test_forecast_messages_lead_and_ids():
    schemas, _ = load_contracts()
    issued = issued_hour(datetime(2026, 12, 7, 14, 29, 5, tzinfo=timezone.utc))
    assert issued == datetime(2026, 12, 7, 14, tzinfo=timezone.utc)
    resp = [_hourly(13, 6), _hourly(13, 6)]            # includes one hour before issued
    msgs = forecast_messages(resp, CELLS, BY_CELL, issued, "x", schemas.SCHEMA_VERSION)
    assert list(msgs[0]) == [f.name for f in schemas.FORECAST_SCHEMA.fields]
    assert sorted({m["lead_h"] for m in msgs}) == [0, 1, 2, 3, 4]
    assert len(msgs) == 5 * 3
    m = next(m for m in msgs if m["station_id"] == "S0003" and m["lead_h"] == 2)
    assert m["event_id"] == "S0003|2026-12-07T14:00:00Z|2026-12-07T16:00:00Z"
    assert m["source"] == "open-meteo-forecast"


def test_cells_from_stations_csv():
    cells, by_cell = load_cells(ROOT / "data" / "stations" / "stations.csv")
    assert len(cells) == 8 and sum(map(len, by_cell.values())) == 969
    p = base_params(cells)
    assert len(p["latitude"].split(",")) == len(p["elevation"].split(",")) == 8
