"""Pure-Python lapse-rate correction (same formula as the Spark column in clean.py)."""


def corrected_temp(t2m, elev_m, cell_elev_m, lapse):
    """t2m_corr = t2m + lapse * (elev_m - cell_elev_m); None stays None."""
    if t2m is None or elev_m is None or cell_elev_m is None:
        return t2m
    return t2m + lapse * (elev_m - cell_elev_m)

