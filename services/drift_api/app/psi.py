"""Population Stability Index between a reference profile (training data) and live counts on the same bins.

  PSI = sum over bins (live% - ref%) * ln(live% / ref%)      stable up to 0.1, moderate up to 0.25, major above 0.25
Bins are the reference's quantile edges plus one bin for missing values, so a feature that suddenly goes NULL
(a broken join, a dead stream) drifts too.
"""
import bisect
import math

EPS = 1e-4         # floor for empty bins: ln(0) is undefined
MODERATE, MAJOR = 0.1, 0.25
MISSING = "missing"


def bin_of(value: float | None, edges: list[float]) -> str:
    """Bin label of a value: the index of its quantile interval, or `missing` for None and NaN.
    Bin i is (edges[i-1], edges[i]], so a value equal to an edge falls in the bin that edge closes. For a 0/1 flag
    whose deciles are all 0 (edges [0.0]), 0 lands in bin "0" and 1 in bin "1", and a shift toward 1 shows as drift."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return MISSING
    return str(bisect.bisect_left(edges, value))


def psi(reference: dict[str, float], live: dict[str, int]) -> float | None:
    """PSI of live counts against reference shares (same bin labels); None without live data."""
    total = sum(live.values())
    if total == 0:
        return None
    out = 0.0
    for b in set(reference) | set(live):
        e = max(reference.get(b, 0.0), EPS)
        a = max(live.get(b, 0) / total, EPS)
        out += (a - e) * math.log(a / e)
    return out


def level(value: float | None) -> str:
    """Drift level of a PSI value."""
    if value is None:
        return "no_data"
    return "major" if value > MAJOR else "moderate" if value > MODERATE else "stable"
