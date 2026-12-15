"""'My location' (Alerts page): towns, GPS result, nearest station. Uses the real stations.csv."""
import sys

import pandas as pd
import pytest

from conftest import ROOT

sys.path.insert(0, str(ROOT / "dashboard"))
from locate import (  # noqa: E402
    GRID_KM, TOWNS, distance_km, location_from_gps, location_summary, nearest_station,
)

STATIONS = pd.read_csv(ROOT / "data" / "stations" / "stations.csv")


def test_distance_km():
    # 0.1 degree of latitude is about 11.1 km
    assert distance_km(32.0, 35.0, [32.1], [35.0])[0] == pytest.approx(11.12, abs=0.05)
    assert distance_km(32.0, 35.0, [32.0], [35.0])[0] == 0


@pytest.mark.parametrize("town", TOWNS, ids=[t[0] for t in TOWNS])
def test_every_town_is_near_a_station_of_its_governorate(town):
    name, _, lat, lon, gov = town
    st, km = nearest_station(STATIONS, lat, lon)
    assert km <= GRID_KM, f"{name}: nearest station {st.station_id} is {km:.1f} km away"
    assert st.gov_name_en == gov, f"{name}: nearest station {st.station_id} is in {st.gov_name_en}"


def test_all_16_governorates_have_a_town():
    assert {t[4] for t in TOWNS} == set(STATIONS.gov_name_en)


def test_gps_result_parsing():
    assert location_from_gps(None) == (None, None)
    ok = {"coords": {"latitude": 32.22, "longitude": 35.25, "accuracy": 40.0}, "timestamp": 1}
    assert location_from_gps(ok) == ({"lat": 32.22, "lon": 35.25, "accuracy_m": 40.0}, None)
    loc, err = location_from_gps({"error": {"code": 1, "message": "User denied Geolocation"}})
    assert loc is None and "refused" in err


def test_summary_with_and_without_alert():
    st, km = nearest_station(STATIONS, 32.2211, 35.2544)          # Nablus
    latest = pd.DataFrame([{"station_id": st.station_id, "type": "frost", "severity": "warning",
                            "window_start": pd.Timestamp("2008-01-13T18:00Z")}])
    s = location_summary("Nablus", st, km, latest)
    assert s["gov"] == "Nablus" and s["alert"]["type"] == "frost" and not s["outside"]
    none = location_summary("Nablus", st, km, pd.DataFrame(columns=["station_id", "type"]))
    assert none["alert"] is None
    far_st, far_km = nearest_station(STATIONS, 33.5, 36.3)        # Damascus: outside the grid
    assert location_summary("x", far_st, far_km, latest)["outside"]
