"""PRD §9.4 Congestion Score (0–100) and tiers, in plain Python (no Spark needed).

    score = round(100 × (0.30·T_norm + 0.30·H_norm + 0.20·W_idx + 0.20·P_ML))
    T_norm = min(active_aircraft_80km / 35, 1)     H_norm = min(holding_count / 8, 1)

The MLlib label uses the same formula without the ML term (``pressure_index``), so the model
learns to forecast exactly the operational pressure the advisor scores.
"""

from __future__ import annotations

import math

TRAFFIC_CAP = 35.0
HOLDING_CAP = 8.0
W_TRAFFIC = 0.30
W_HOLDING = 0.30
W_WEATHER = 0.20
W_ML = 0.20

TIER_NORMAL = "NORMAL"
TIER_HOLD_ADVISORY = "HOLD_ADVISORY"
TIER_CRITICAL = "CRITICAL"
HOLD_ADVISORY_MIN_SCORE = 40
CRITICAL_MIN_SCORE = 70


def _unit(value: float) -> float:
    return min(1.0, max(0.0, float(value)))


def traffic_norm(active_aircraft_80km: float) -> float:
    return _unit(active_aircraft_80km / TRAFFIC_CAP)


def holding_norm(holding_count: float) -> float:
    return _unit(holding_count / HOLDING_CAP)


def congestion_score(active_aircraft_80km: float, holding_count: float, weather_severity_idx: float,
                     ml_risk_prob_60m: float) -> int:
    """PRD §9.4 score, rounded half-up (Python's round() would turn 64.5 into 64)."""
    raw = 100.0 * (
        W_TRAFFIC * traffic_norm(active_aircraft_80km)
        + W_HOLDING * holding_norm(holding_count)
        + W_WEATHER * _unit(weather_severity_idx)
        + W_ML * _unit(ml_risk_prob_60m)
    )
    return int(math.floor(raw + 0.5))


def tier_for(score: int) -> str:
    if score >= CRITICAL_MIN_SCORE:
        return TIER_CRITICAL
    if score >= HOLD_ADVISORY_MIN_SCORE:
        return TIER_HOLD_ADVISORY
    return TIER_NORMAL


def pressure_index(active_aircraft_80km: float, holding_count: float, weather_severity_idx: float) -> float:
    """Score without the ML term, rescaled to [0, 1] (weights 0.30/0.30/0.20 over their sum 0.80)."""
    return (
        W_TRAFFIC * traffic_norm(active_aircraft_80km)
        + W_HOLDING * holding_norm(holding_count)
        + W_WEATHER * _unit(weather_severity_idx)
    ) / (W_TRAFFIC + W_HOLDING + W_WEATHER)
