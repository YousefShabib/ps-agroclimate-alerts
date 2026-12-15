"""Q4 pure helpers: which events an hour counts as, and a fallback exact top-k (when mawsim_pds is absent)."""
from collections import Counter


def alert_events(t2m_corr, precip, th: dict) -> list:
    """Event types for which this hour is an alert-hour (an hour may be both frost and wet)."""
    g = th["governorate_alert_hours"]
    ev = []
    if t2m_corr is not None and t2m_corr < g["frost_hour"]["t2m_corr_below"]:
        ev.append("frost_hour")
    if t2m_corr is not None and t2m_corr > g["heat_hour"]["t2m_corr_above"]:
        ev.append("heat_hour")
    if precip is not None and precip >= g["wet_hour"]["precip_at_least_mm"]:
        ev.append("wet_hour")
    return ev


def cms_key(gov_code: str, station_id: str, local_day: str, event_type: str) -> str:
    return f"{gov_code}|{station_id}|{local_day}|{event_type}"



def parse_cms_key(key: str):
    gov, station, day, event = key.split("|")
    return gov, station, day, event


class ExactTopK:
    """Same API as mawsim_pds.TopK but exact (Counter). Used only if mawsim_pds is not installed."""

    def __init__(self, k: int, cms=None):
        self.k, self._c = k, Counter()

    def update(self, keys):
        self._c.update(keys)

    def items(self):
        return self._c.most_common(self.k)

