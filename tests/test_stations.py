"""Checks on the committed stations.csv and the cell assignment."""
import pandas as pd

from build_stations import COLUMNS, cell_of
from conftest import ROOT

STATIONS = pd.read_csv(ROOT / "data" / "stations" / "stations.csv", dtype={"station_id": str})


def test_columns_match_contract():
    assert list(STATIONS.columns) == COLUMNS


def test_no_nulls_and_unique_ids():
    assert STATIONS.notna().all().all()
    assert STATIONS.station_id.is_unique
    assert STATIONS.station_id.str.fullmatch(r"S\d{4}").all()


def test_all_16_governorates_and_both_regions():
    assert STATIONS.gov_code.nunique() == 16
    assert set(STATIONS.region) == {"WB", "GZ"}
    assert 800 <= len(STATIONS) <= 1100


def test_cell_of_rounds_to_merra2_centres():
    assert cell_of(31.9, 35.2) == ("c_32.00_35.000", 32.0, 35.0)
    assert cell_of(31.74, 35.32) == ("c_31.50_35.625", 31.5, 35.625)


def test_every_station_uses_its_own_cell():
    for row in STATIONS.sample(50, random_state=1).itertuples():
        assert cell_of(row.lat, row.lon)[0] == row.cell_id
