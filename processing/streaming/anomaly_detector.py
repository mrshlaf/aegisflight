"""Live anomaly detection (PRD §9.2, FR-06) and the driver-side airspace state behind the Gold sinks.

Stateless detectors (rapid descent, emergency squawk) are Spark Column expressions evaluated on the
executors. Holding-pattern detection needs the ordered heading history of each aircraft across
micro-batches, so it runs in ``HoldingTracker``: a per-``icao24`` 10-minute sliding window of
(event_time, true_track) points kept on the driver. Fleet size is bounded (<= ~1,500 aircraft in the
SEA bounding box, <= 600 points each), so the state stays a few MB; it is snapshotted per batch id
next to the Spark checkpoint so a restarted job resumes with identical results (see
``StateSnapshotStore`` in stream_job.py).

Everything except the ``*_col`` helpers is plain Python and unit-testable without Spark.
"""

from __future__ import annotations

import bisect
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Iterable

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import Column

# PRD §9.2 thresholds
HOLDING_WINDOW_SEC = 600.0  # sliding window 10 minutes
HOLDING_TURN_DEG = 360.0  # cumulative |Δtrue_track| >= 360°
HOLDING_MAX_ALT_M = 6500.0  # baro_altitude_m < 6500 m
HOLDING_MAX_GAP_SEC = 180.0  # a gap longer than this breaks the turn sequence (transponder dropout)
RAPID_DESCENT_MS = -15.0  # vertical_rate_ms < -15.0
EMERGENCY_SQUAWKS = ("7500", "7600", "7700")
MAX_POINTS_PER_AIRCRAFT = 600

# Serving state retention (event-time seconds)
ACTIVE_AIRCRAFT_TTL_SEC = 300.0  # aircraft unseen for 5 min drop out of hub KPIs
ANOMALY_TTL_SEC = 600.0  # an anomaly stays in the live feed 10 min after its last confirmation

ANOMALY_HOLDING = "HOLDING_PATTERN"
ANOMALY_RAPID_DESCENT = "RAPID_DESCENT"
ANOMALY_SQUAWK = "EMERGENCY_SQUAWK"


# --------------------------------------------------------------------------------------------
# Stateless detectors
# --------------------------------------------------------------------------------------------


def heading_delta_deg(prev_deg: float, curr_deg: float) -> float:
    """Shortest absolute angle between two headings: |((θt − θt−1 + 180) mod 360) − 180|."""
    return abs(((curr_deg - prev_deg + 180.0) % 360.0) - 180.0)


def is_rapid_descent(vertical_rate_ms: float | None) -> bool:
    return vertical_rate_ms is not None and vertical_rate_ms < RAPID_DESCENT_MS


def is_emergency_squawk(squawk: str | None) -> bool:
    return squawk is not None and str(squawk).strip() in EMERGENCY_SQUAWKS


def rapid_descent_col(vertical_rate: "Column") -> "Column":
    from pyspark.sql import functions as F

    return F.coalesce(vertical_rate < F.lit(RAPID_DESCENT_MS), F.lit(False))


def emergency_squawk_col(squawk: "Column") -> "Column":
    from pyspark.sql import functions as F

    return F.coalesce(F.trim(squawk).isin(*EMERGENCY_SQUAWKS), F.lit(False))


def anomaly_severity(anomaly_type: str, *, squawk: str | None = None, vertical_rate_ms: float | None = None,
                     holding_duration_min: float | None = None) -> str:
    """Map an anomaly to CRITICAL / HIGH / MEDIUM for the live feed."""
    if anomaly_type == ANOMALY_SQUAWK:
        return "HIGH" if str(squawk).strip() == "7600" else "CRITICAL"  # 7600 = radio failure
    if anomaly_type == ANOMALY_RAPID_DESCENT:
        return "HIGH" if vertical_rate_ms is not None and vertical_rate_ms < -25.0 else "MEDIUM"
    if anomaly_type == ANOMALY_HOLDING:
        return "HIGH" if holding_duration_min is not None and holding_duration_min >= 15.0 else "MEDIUM"
    return "LOW"


# --------------------------------------------------------------------------------------------
# Holding-pattern tracker (stateful, per icao24)
# --------------------------------------------------------------------------------------------


@dataclass
class HoldingResult:
    is_holding: bool
    cumulative_turn_deg: float
    holding_duration_min: float


@dataclass
class _Track:
    points: list[tuple[float, float]] = field(default_factory=list)  # (epoch_s, true_track_deg), sorted
    holding_since: float | None = None
    last_seen: float = 0.0


class HoldingTracker:
    """Per-aircraft 10-minute sliding window of headings inside an approach zone."""

    def __init__(self, window_sec: float = HOLDING_WINDOW_SEC, turn_deg: float = HOLDING_TURN_DEG,
                 max_alt_m: float = HOLDING_MAX_ALT_M, max_gap_sec: float = HOLDING_MAX_GAP_SEC) -> None:
        self.window_sec = window_sec
        self.turn_deg = turn_deg
        self.max_alt_m = max_alt_m
        self.max_gap_sec = max_gap_sec
        self._tracks: dict[str, _Track] = {}

    def __len__(self) -> int:
        return len(self._tracks)

    def update(self, icao24: str, epoch_s: float, true_track_deg: float | None, in_approach_zone: bool,
               on_ground: bool, baro_altitude_m: float | None) -> HoldingResult:
        """Feed one position (any order) and return the holding verdict at that position."""
        eligible = (
            in_approach_zone
            and not on_ground
            and true_track_deg is not None
            and baro_altitude_m is not None
            and baro_altitude_m < self.max_alt_m
        )
        if not eligible:
            # Leaving the zone, landing or climbing above 6,500 m ends the episode.
            track = self._tracks.get(icao24)
            if track is not None:
                track.points.clear()
                track.holding_since = None
                track.last_seen = max(track.last_seen, epoch_s)
            return HoldingResult(False, 0.0, 0.0)

        track = self._tracks.setdefault(icao24, _Track())
        track.last_seen = max(track.last_seen, epoch_s)
        point = (float(epoch_s), float(true_track_deg) % 360.0)
        idx = bisect.bisect_left(track.points, point)
        if idx < len(track.points) and track.points[idx][0] == point[0]:
            track.points[idx] = point  # same timestamp re-delivered: keep latest value
        else:
            track.points.insert(idx, point)

        newest = track.points[-1][0]
        cutoff = newest - self.window_sec
        while track.points and track.points[0][0] < cutoff:
            track.points.pop(0)
        if len(track.points) > MAX_POINTS_PER_AIRCRAFT:
            del track.points[: len(track.points) - MAX_POINTS_PER_AIRCRAFT]

        cumulative = 0.0
        run_start = track.points[0][0]
        for (t_prev, h_prev), (t_curr, h_curr) in zip(track.points, track.points[1:]):
            if t_curr - t_prev > self.max_gap_sec:
                cumulative = 0.0  # dropout: turning evidence before the gap no longer counts
                run_start = t_curr
                continue
            cumulative += heading_delta_deg(h_prev, h_curr)

        holding = cumulative >= self.turn_deg
        if holding:
            if track.holding_since is None:
                track.holding_since = run_start
            duration_min = max(0.0, (newest - track.holding_since) / 60.0)
        else:
            track.holding_since = None
            duration_min = 0.0
        return HoldingResult(holding, round(cumulative, 2), round(duration_min, 2))

    def prune(self, now_epoch_s: float, ttl_sec: float = ANOMALY_TTL_SEC) -> int:
        stale = [k for k, t in self._tracks.items() if now_epoch_s - t.last_seen > ttl_sec]
        for key in stale:
            del self._tracks[key]
        return len(stale)

    def to_dict(self) -> dict[str, Any]:
        return {
            k: {"points": t.points, "holding_since": t.holding_since, "last_seen": t.last_seen}
            for k, t in self._tracks.items()
        }

    def load_dict(self, data: dict[str, Any]) -> None:
        self._tracks = {
            k: _Track(
                points=[(float(p[0]), float(p[1])) for p in v.get("points", [])],
                holding_since=v.get("holding_since"),
                last_seen=float(v.get("last_seen", 0.0)),
            )
            for k, v in (data or {}).items()
        }


# --------------------------------------------------------------------------------------------
# Airspace state -> Gold live sinks (hub_kpi_live, anomalies_live)
# --------------------------------------------------------------------------------------------


def epoch_to_dt(epoch_s: float) -> datetime:
    return datetime.fromtimestamp(epoch_s, tz=timezone.utc)


class AirspaceState:
    """Latest position per aircraft + active anomaly registry, fed row by row on the driver."""

    def __init__(self, active_ttl_sec: float = ACTIVE_AIRCRAFT_TTL_SEC, anomaly_ttl_sec: float = ANOMALY_TTL_SEC):
        self.active_ttl_sec = active_ttl_sec
        self.anomaly_ttl_sec = anomaly_ttl_sec
        self.holding = HoldingTracker()
        self.aircraft: dict[str, dict[str, Any]] = {}
        self.anomalies: dict[str, dict[str, Any]] = {}  # key "<icao24>|<anomaly_type>"
        self.clock: float = 0.0  # max event-time seen (epoch seconds)

    def observe(self, row: dict[str, Any]) -> HoldingResult:
        """Process one enriched telemetry row (keys follow the Silver schema, event time in ``epoch_s``)."""
        icao24 = row["icao24"]
        epoch_s = float(row["epoch_s"])
        self.clock = max(self.clock, epoch_s)
        result = self.holding.update(
            icao24,
            epoch_s,
            row.get("true_track_deg"),
            bool(row.get("in_approach_zone")),
            bool(row.get("on_ground")),
            row.get("baro_altitude_m"),
        )

        latest = self.aircraft.get(icao24)
        if latest is None or epoch_s >= latest["epoch_s"]:
            self.aircraft[icao24] = {
                "epoch_s": epoch_s,
                "callsign": row.get("callsign"),
                "nearest_hub": row.get("nearest_hub"),
                "in_approach_zone": bool(row.get("in_approach_zone")),
                "on_ground": bool(row.get("on_ground")),
                "baro_altitude_m": row.get("baro_altitude_m"),
                "velocity_ms": row.get("velocity_ms"),
                "is_holding": result.is_holding,
                "is_rapid_descent": bool(row.get("is_rapid_descent")),
                "latitude": row.get("latitude"),
                "longitude": row.get("longitude"),
                "true_track_deg": row.get("true_track_deg"),
                "vertical_rate_ms": row.get("vertical_rate_ms"),
                "squawk": row.get("squawk"),
                "distance_km": row.get("distance_km"),
                "is_emergency_squawk": bool(row.get("is_emergency_squawk")),
            }

        if result.is_holding:
            self._raise(row, ANOMALY_HOLDING, epoch_s, holding_duration_min=result.holding_duration_min)
        if row.get("is_rapid_descent"):
            self._raise(row, ANOMALY_RAPID_DESCENT, epoch_s)
        if row.get("is_emergency_squawk"):
            self._raise(row, ANOMALY_SQUAWK, epoch_s)
        return result

    def _raise(self, row: dict[str, Any], anomaly_type: str, epoch_s: float,
               holding_duration_min: float = 0.0) -> None:
        key = f"{row['icao24']}|{anomaly_type}"
        current = self.anomalies.get(key)
        if current is not None and epoch_s < current["last_seen"]:
            return  # older than what we already show
        first_seen = current["detected_at"] if current is not None else epoch_s
        self.anomalies[key] = {
            "icao24": row["icao24"],
            "callsign": row.get("callsign"),
            "nearest_hub": row.get("nearest_hub"),
            "anomaly_type": anomaly_type,
            "severity": anomaly_severity(
                anomaly_type,
                squawk=row.get("squawk"),
                vertical_rate_ms=row.get("vertical_rate_ms"),
                holding_duration_min=holding_duration_min,
            ),
            "detected_at": first_seen,
            "last_seen": epoch_s,
            "holding_duration_min": float(holding_duration_min),
            "latitude": row.get("latitude"),
            "longitude": row.get("longitude"),
            "baro_altitude_m": row.get("baro_altitude_m"),
        }

    def prune(self) -> None:
        now = self.clock
        self.aircraft = {k: v for k, v in self.aircraft.items() if now - v["epoch_s"] <= self.active_ttl_sec}
        self.anomalies = {k: v for k, v in self.anomalies.items() if now - v["last_seen"] <= self.anomaly_ttl_sec}
        self.holding.prune(now, self.anomaly_ttl_sec)

    def hub_kpis(self, hub_codes: Iterable[str], weather: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
        """One row per hub following the ``hub_kpi_live`` contract (PRD §8.6)."""
        window_end = epoch_to_dt(self.clock) if self.clock else datetime.now(timezone.utc)
        rows: list[dict[str, Any]] = []
        for hub in hub_codes:
            airborne = [
                a for a in self.aircraft.values()
                if a["nearest_hub"] == hub and a["in_approach_zone"] and not a["on_ground"]
            ]
            alts = [a["baro_altitude_m"] for a in airborne if a["baro_altitude_m"] is not None]
            vels = [a["velocity_ms"] for a in airborne if a["velocity_ms"] is not None]
            wx = weather.get(hub, {})
            rows.append(
                {
                    "hub_code": hub,
                    "window_end": window_end,
                    "active_aircraft_80km": len(airborne),
                    "holding_count": sum(1 for a in airborne if a["is_holding"]),
                    "rapid_descent_count": sum(1 for a in airborne if a["is_rapid_descent"]),
                    "avg_altitude_m": round(sum(alts) / len(alts), 1) if alts else None,
                    "avg_velocity_ms": round(sum(vels) / len(vels), 2) if vels else None,
                    "wind_speed_kmh": wx.get("wind_speed_kmh"),
                    "precipitation_mm": wx.get("precipitation_mm"),
                    "visibility_m": wx.get("visibility_m"),
                }
            )
        return rows

    def live_aircraft(self) -> list[dict[str, Any]]:
        """Rows for ``aircraft_live``: latest position of every tracked aircraft (3D radar layer)."""
        out = []
        for icao24, a in self.aircraft.items():
            if a.get("latitude") is None or a.get("longitude") is None:
                continue  # restored from a snapshot written before positions were kept
            out.append(
                {
                    "icao24": icao24,
                    "callsign": a.get("callsign"),
                    "nearest_hub": a.get("nearest_hub"),
                    "distance_km": a.get("distance_km"),
                    "in_approach_zone": bool(a.get("in_approach_zone")),
                    "on_ground": bool(a.get("on_ground")),
                    "latitude": a["latitude"],
                    "longitude": a["longitude"],
                    "baro_altitude_m": a.get("baro_altitude_m"),
                    "velocity_ms": a.get("velocity_ms"),
                    "true_track_deg": a.get("true_track_deg"),
                    "vertical_rate_ms": a.get("vertical_rate_ms"),
                    "squawk": a.get("squawk"),
                    "is_holding": bool(a.get("is_holding")),
                    "is_rapid_descent": bool(a.get("is_rapid_descent")),
                    "is_emergency_squawk": bool(a.get("is_emergency_squawk")),
                    "last_seen": epoch_to_dt(a["epoch_s"]),
                }
            )
        return out

    def active_anomalies(self) -> list[dict[str, Any]]:
        """Rows for ``anomalies_live`` (PRD §8.6), most severe and most recent first."""
        rank = {"CRITICAL": 0, "HIGH": 1, "MEDIUM": 2, "LOW": 3}
        out = []
        for a in self.anomalies.values():
            out.append(
                {
                    "icao24": a["icao24"],
                    "callsign": a["callsign"],
                    "nearest_hub": a["nearest_hub"],
                    "anomaly_type": a["anomaly_type"],
                    "severity": a["severity"],
                    "detected_at": epoch_to_dt(a["detected_at"]),
                    "holding_duration_min": a["holding_duration_min"],
                    "latitude": a["latitude"],
                    "longitude": a["longitude"],
                    "baro_altitude_m": a["baro_altitude_m"],
                }
            )
        out.sort(key=lambda r: (rank.get(r["severity"], 9), -r["detected_at"].timestamp()))
        return out

    def to_dict(self) -> dict[str, Any]:
        return {
            "clock": self.clock,
            "aircraft": self.aircraft,
            "anomalies": self.anomalies,
            "holding": self.holding.to_dict(),
        }

    def load_dict(self, data: dict[str, Any]) -> None:
        self.clock = float(data.get("clock", 0.0))
        self.aircraft = dict(data.get("aircraft", {}))
        self.anomalies = dict(data.get("anomalies", {}))
        self.holding.load_dict(data.get("holding", {}))
