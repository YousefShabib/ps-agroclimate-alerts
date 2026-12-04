"""POWER JSON -> Parquet frame: fill values, end-of-hour timestamps, unpublished tail."""
import pandas as pd

from download_power import COLUMNS, to_frame

CELL = pd.Series({"cell_id": "c_32.00_35.000", "cell_lat": 32.0, "cell_lon": 35.0, "cell_elev_m": 280.5})


def payload(values):
    keys = ["2021122000", "2021122001", "2021122002"]
    par = {p: dict(zip(keys, values[p])) for p in ("T2M", "RH2M", "WS2M", "PRECTOTCORR")}
    return {"properties": {"parameter": par}}


def test_ts_is_end_of_hour_and_fill_becomes_null():
    df = to_frame(payload({"T2M": [1.0, -999.0, 3.0], "RH2M": [80, 81, 82],
                           "WS2M": [2, 2, 2], "PRECTOTCORR": [0, 0.5, 0]}), CELL)
    assert list(df.columns) == COLUMNS
    assert df.ts.iloc[0] == pd.Timestamp("2021-12-20T01:00:00Z")
    assert pd.isna(df.t2m.iloc[1]) and df.precip.iloc[1] == 0.5


def test_unpublished_trailing_hours_are_dropped():
    df = to_frame(payload({"T2M": [1.0, -999.0, -999.0], "RH2M": [80, -999.0, -999.0],
                           "WS2M": [2, -999.0, -999.0], "PRECTOTCORR": [0, -999.0, -999.0]}), CELL)
    assert len(df) == 1
