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
