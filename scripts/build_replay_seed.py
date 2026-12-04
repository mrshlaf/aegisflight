#!/usr/bin/env python3
"""Idempotent live data snapshot fetcher and ADS-B replay seed generator for AegisFlight.

Fetches live OpenSky Network ADS-B state vectors (SEA bounding box) and live Open-Meteo
weather for the 5 primary SEA hubs (CGK, SIN, KUL, DPS, SUB), then expands realistic
10-second step trajectories (including 360-degree holding patterns, rapid descents,
and squawk 7700 emergency scenarios) into >=200,000 PRD §8.1-compliant JSONL rows.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import logging
import math
import os
from pathlib import Path
import random
import sys
import time
from typing import Any

import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
LOGGER = logging.getLogger("build_replay_seed")

EARTH_RADIUS_KM = 6371.0

AIRSPACE_BBOX = {
    "lamin": -11.0,
    "lomin": 95.0,
    "lamax": 8.0,
    "lomax": 141.0,
}

OPENSKY_URL = "https://opensky-network.org/api/states/all"
OPENMETEO_URL = "https://api.open-meteo.com/v1/forecast"

HUBS: dict[str, dict[str, Any]] = {
    "CGK": {
        "hub_code": "CGK",
        "icao": "WIII",
        "name": "Soekarno-Hatta International Airport",
        "country": "Indonesia",
        "latitude": -6.125556,
        "longitude": 106.655833,
        "approach_radius_km": 80.0,
    },
    "SIN": {
        "hub_code": "SIN",
        "icao": "WSSS",
        "name": "Singapore Changi Airport",
        "country": "Singapore",
        "latitude": 1.350189,
        "longitude": 103.994433,
        "approach_radius_km": 80.0,
    },
    "KUL": {
        "hub_code": "KUL",
        "icao": "WMKK",
        "name": "Kuala Lumpur International Airport",
        "country": "Malaysia",
        "latitude": 2.745578,
        "longitude": 101.709917,
        "approach_radius_km": 80.0,
    },
    "DPS": {
        "hub_code": "DPS",
        "icao": "WADD",
        "name": "I Gusti Ngurah Rai International Airport",
        "country": "Indonesia",
        "latitude": -8.748169,
        "longitude": 115.167172,
        "approach_radius_km": 80.0,
    },
    "SUB": {
        "hub_code": "SUB",
        "icao": "WARR",
        "name": "Juanda International Airport",
        "country": "Indonesia",
        "latitude": -7.379831,
        "longitude": 112.786858,
        "approach_radius_km": 80.0,
    },
}

CORRIDORS: list[tuple[str, str]] = [
    ("CGK", "SIN"),
    ("SIN", "CGK"),
    ("CGK", "KUL"),
    ("KUL", "CGK"),
    ("CGK", "DPS"),
    ("DPS", "CGK"),
    ("CGK", "SUB"),
    ("SUB", "CGK"),
    ("SIN", "KUL"),
    ("KUL", "SIN"),
]

CARRIERS: list[tuple[str, str, str]] = [
    ("GIA", "Indonesia", "8a"),
    ("LNI", "Indonesia", "8a"),
    ("BTK", "Indonesia", "8a"),
    ("CTV", "Indonesia", "8a"),
    ("AWQ", "Indonesia", "8a"),
    ("SJY", "Indonesia", "8a"),
    ("SIA", "Singapore", "76"),
    ("TGW", "Singapore", "76"),
    ("MAS", "Malaysia", "75"),
    ("AXM", "Malaysia", "75"),
    ("MXD", "Malaysia", "75"),
]

PRD_8_1_FIELDS = (
    "icao24",
    "callsign",
    "origin_country",
    "event_time",
    "ingest_ts",
    "latitude",
    "longitude",
    "baro_altitude_m",
    "geo_altitude_m",
    "on_ground",
    "velocity_ms",
    "true_track_deg",
    "vertical_rate_ms",
    "squawk",
    "source_mode",
)


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Compute great-circle distance in kilometers using the Haversine formula."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    )
    return 2.0 * EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(a)))


def initial_bearing_deg(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Compute forward azimuth in degrees [0, 360) from point 1 to point 2."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dlambda = math.radians(lon2 - lon1)
    y = math.sin(dlambda) * math.cos(phi2)
    x = math.cos(phi1) * math.sin(phi2) - math.sin(phi1) * math.cos(phi2) * math.cos(dlambda)
    return (math.degrees(math.atan2(y, x)) + 360.0) % 360.0


def move_point(lat: float, lon: float, bearing_deg: float, distance_km: float) -> tuple[float, float]:
    """Propagate geographic position along a great-circle bearing by distance_km."""
    angular_dist = distance_km / EARTH_RADIUS_KM
    bearing = math.radians(bearing_deg)
    phi1 = math.radians(lat)
    lambda1 = math.radians(lon)

    phi2 = math.asin(
        math.sin(phi1) * math.cos(angular_dist)
        + math.cos(phi1) * math.sin(angular_dist) * math.cos(bearing)
    )
    lambda2 = lambda1 + math.atan2(
        math.sin(bearing) * math.sin(angular_dist) * math.cos(phi1),
        math.cos(angular_dist) - math.sin(phi1) * math.sin(phi2),
    )
    new_lat = math.degrees(phi2)
    new_lon = ((math.degrees(lambda2) + 540.0) % 360.0) - 180.0
    return new_lat, new_lon


def shortest_angle_diff(target_deg: float, current_deg: float) -> float:
    """Return signed shortest angular delta in [-180, 180)."""
    return ((target_deg - current_deg + 180.0) % 360.0) - 180.0


def clamp_to_bbox(lat: float, lon: float) -> tuple[float, float, bool]:
    """Clamp coordinates inside the SEA bounding box and report whether clamped."""
    clamped = False
    if lat < AIRSPACE_BBOX["lamin"]:
        lat = AIRSPACE_BBOX["lamin"] + 0.05
        clamped = True
    elif lat > AIRSPACE_BBOX["lamax"]:
        lat = AIRSPACE_BBOX["lamax"] - 0.05
        clamped = True
    if lon < AIRSPACE_BBOX["lomin"]:
        lon = AIRSPACE_BBOX["lomin"] + 0.05
        clamped = True
    elif lon > AIRSPACE_BBOX["lomax"]:
        lon = AIRSPACE_BBOX["lomax"] - 0.05
        clamped = True
    return lat, lon, clamped


def compute_weather_severity_idx(
    precip_mm: float, wind_gusts_kmh: float, visibility_m: float
) -> float:
    """Compute weather_severity_idx in [0, 1] matching PRD §9.3."""
    precip_term = 0.40 * min(max(precip_mm, 0.0) / 15.0, 1.0)
    gust_term = 0.35 * min(max(wind_gusts_kmh, 0.0) / 55.0, 1.0)
    vis_term = 0.25 * max(0.0, 1.0 - max(visibility_m, 0.0) / 10000.0)
    return round(min(1.0, precip_term + gust_term + vis_term), 4)


def atomic_write_json(path: Path, payload: Any) -> None:
    """Write JSON atomically via temp file replacement."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    with tmp_path.open("w", encoding="utf-8", newline="\n") as fh:
        json.dump(payload, fh, indent=2, ensure_ascii=False)
        fh.write("\n")
    os.replace(tmp_path, path)


def fetch_opensky_live(
    snapshot_path: Path, skip_live_fetch: bool = False
) -> dict[str, Any]:
    """Fetch live OpenSky states within SEA bbox; fall back gracefully on error/429."""
    if skip_live_fetch and snapshot_path.exists():
        LOGGER.info("Using cached OpenSky snapshot from %s", snapshot_path)
        return json.loads(snapshot_path.read_text(encoding="utf-8"))

    username = os.environ.get("OPENSKY_USERNAME", "").strip()
    password = os.environ.get("OPENSKY_PASSWORD", "").strip()
    auth = (username, password) if username and password else None

    headers = {"User-Agent": "AegisFlight-ReplaySeedBuilder/1.0"}
    last_error: str | None = None
    status_code: int | None = None

    for attempt in range(1, 4):
        try:
            resp = requests.get(
                OPENSKY_URL,
                params=AIRSPACE_BBOX,
                auth=auth,
                headers=headers,
                timeout=20,
            )
            status_code = resp.status_code
            if resp.status_code == 200:
                raw = resp.json()
                states = raw.get("states") or []
                if states:
                    payload = {
                        "fetched_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "source_url": OPENSKY_URL,
                        "bbox": AIRSPACE_BBOX,
                        "http_status": 200,
                        "states_count": len(states),
                        "fallback_used": False,
                        "time": raw.get("time"),
                        "states": states,
                    }
                    atomic_write_json(snapshot_path, payload)
                    LOGGER.info(
                        "Fetched %d live aircraft from OpenSky Network (time=%s)",
                        len(states),
                        raw.get("time"),
                    )
                    return payload
                last_error = "OpenSky returned 200 with empty states"
                LOGGER.warning("%s (attempt %d/3)", last_error, attempt)
            elif resp.status_code == 429:
                last_error = "OpenSky HTTP 429 rate-limited"
                LOGGER.warning("%s (attempt %d/3)", last_error, attempt)
            else:
                last_error = f"OpenSky HTTP {resp.status_code}"
                LOGGER.warning("%s (attempt %d/3)", last_error, attempt)
        except requests.RequestException as exc:
            last_error = str(exc)
            LOGGER.warning("OpenSky request error on attempt %d/3: %s", attempt, exc)

        if attempt < 3:
            time.sleep(2 * attempt)

    if snapshot_path.exists():
        try:
            cached = json.loads(snapshot_path.read_text(encoding="utf-8"))
            if cached.get("states"):
                LOGGER.warning(
                    "Falling back to previously cached OpenSky snapshot (%d aircraft) due to: %s",
                    len(cached["states"]),
                    last_error,
                )
                return cached
        except (OSError, json.JSONDecodeError):
            pass

    LOGGER.warning(
        "OpenSky live unavailable (%s); saving empty snapshot and supplementing via 5-hub templates.",
        last_error,
    )
    fallback_payload = {
        "fetched_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source_url": OPENSKY_URL,
        "bbox": AIRSPACE_BBOX,
        "http_status": status_code,
        "states_count": 0,
        "fallback_used": True,
        "error": last_error,
        "time": int(datetime.now(timezone.utc).timestamp()),
        "states": [],
    }
    atomic_write_json(snapshot_path, fallback_payload)
    return fallback_payload


def fetch_openmeteo_live(
    snapshot_path: Path, skip_live_fetch: bool = False
) -> dict[str, Any]:
    """Fetch live Open-Meteo current weather for all 5 SEA hubs."""
    if skip_live_fetch and snapshot_path.exists():
        LOGGER.info("Using cached Open-Meteo snapshot from %s", snapshot_path)
        return json.loads(snapshot_path.read_text(encoding="utf-8"))

    existing_hubs: dict[str, Any] = {}
    if snapshot_path.exists():
        try:
            existing_hubs = json.loads(snapshot_path.read_text(encoding="utf-8")).get("hubs", {})
        except (OSError, json.JSONDecodeError):
            existing_hubs = {}

    hubs_summary: dict[str, Any] = {}
    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    for hub_code, meta in HUBS.items():
        params = {
            "latitude": meta["latitude"],
            "longitude": meta["longitude"],
            "current": "wind_speed_10m,wind_gusts_10m,precipitation,visibility,weather_code",
            "timezone": "UTC",
        }
        hub_entry: dict[str, Any] | None = None
        last_err: str | None = None

        for attempt in range(1, 4):
            try:
                resp = requests.get(OPENMETEO_URL, params=params, timeout=15)
                if resp.status_code == 200:
                    data = resp.json()
                    cur = data.get("current") or {}
                    wind_speed = float(cur.get("wind_speed_10m") or 0.0)
                    wind_gusts = float(cur.get("wind_gusts_10m") or wind_speed)
                    precip = float(cur.get("precipitation") or 0.0)
                    visibility = float(cur.get("visibility") or 10000.0)
                    weather_code = int(cur.get("weather_code") or 0)
                    raw_time = str(cur.get("time") or fetched_at)
                    if len(raw_time) == 16:
                        raw_time = raw_time + ":00Z"
                    elif not raw_time.endswith("Z"):
                        raw_time = raw_time + "Z"

                    hub_entry = {
                        "hub_code": hub_code,
                        "icao": meta["icao"],
                        "name": meta["name"],
                        "country": meta["country"],
                        "latitude": meta["latitude"],
                        "longitude": meta["longitude"],
                        "event_time": raw_time,
                        "wind_speed_kmh": round(wind_speed, 2),
                        "wind_gusts_kmh": round(wind_gusts, 2),
                        "precipitation_mm": round(precip, 2),
                        "visibility_m": round(visibility, 1),
                        "weather_code": weather_code,
                        "weather_severity_idx": compute_weather_severity_idx(
                            precip, wind_gusts, visibility
                        ),
                        "fallback_used": False,
                        "raw_current": cur,
                    }
                    LOGGER.info(
                        "Open-Meteo %s: wind=%.1f km/h, gusts=%.1f km/h, precip=%.1f mm, vis=%.0f m, code=%d, sev=%.2f",
                        hub_code,
                        wind_speed,
                        wind_gusts,
                        precip,
                        visibility,
                        weather_code,
                        hub_entry["weather_severity_idx"],
                    )
                    break
                last_err = f"HTTP {resp.status_code}"
            except requests.RequestException as exc:
                last_err = str(exc)
            if attempt < 3:
                time.sleep(1.5 * attempt)

        if hub_entry is None:
            if hub_code in existing_hubs:
                hub_entry = dict(existing_hubs[hub_code])
                hub_entry["fallback_used"] = True
                LOGGER.warning("Open-Meteo %s failed (%s); reused cached entry", hub_code, last_err)
            else:
                hub_entry = {
                    "hub_code": hub_code,
                    "icao": meta["icao"],
                    "name": meta["name"],
                    "country": meta["country"],
                    "latitude": meta["latitude"],
                    "longitude": meta["longitude"],
                    "event_time": fetched_at,
                    "wind_speed_kmh": 14.0,
                    "wind_gusts_kmh": 22.0,
                    "precipitation_mm": 0.4,
                    "visibility_m": 9000.0,
                    "weather_code": 2,
                    "weather_severity_idx": compute_weather_severity_idx(0.4, 22.0, 9000.0),
                    "fallback_used": True,
                    "error": last_err,
                }
                LOGGER.warning("Open-Meteo %s failed (%s); used synthetic fallback", hub_code, last_err)

        hubs_summary[hub_code] = hub_entry

    summary_payload = {
        "fetched_at": fetched_at,
        "source": "open-meteo",
        "source_url": OPENMETEO_URL,
        "hub_count": len(hubs_summary),
        "hubs": hubs_summary,
    }
    atomic_write_json(snapshot_path, summary_payload)
    return summary_payload


@dataclass
class FlightAgent:
    """Stateful aircraft simulation agent for deterministic 10-second trajectory stepping."""

    icao24: str
    callsign: str
    origin_country: str
    latitude: float
    longitude: float
    baro_altitude_m: float
    geo_altitude_m: float
    on_ground: bool
    velocity_ms: float
    true_track_deg: float
    vertical_rate_ms: float
    squawk: str
    dest_hub: str
    cruise_speed_ms: float
    cruise_alt_m: float
    phase: str  # climb | cruise | descent | hold | rapid_descent | ground
    scenario: str  # normal | holding | rapid_descent | squawk_7700
    hold_steps_remaining: int = 0
    hold_turn_rate_deg: float = 12.0
    rapid_descent_steps_remaining: int = 0
    emergency_steps_remaining: int = 0
    normal_squawk: str = "2145"
    is_live_seed: bool = False
    completed: bool = False
    steps_alive: int = 0


def nearest_hub_for_coords(lat: float, lon: float) -> tuple[str, float]:
    """Return (hub_code, distance_km) for the nearest SEA hub."""
    best_hub = "CGK"
    best_dist = float("inf")
    for code, meta in HUBS.items():
        dist = haversine_km(lat, lon, meta["latitude"], meta["longitude"])
        if dist < best_dist:
            best_dist = dist
            best_hub = code
    return best_hub, best_dist


def choose_target_hub(lat: float, lon: float, track_deg: float, rng: random.Random) -> str:
    """Pick a plausible destination hub roughly aligned with heading or different from nearest."""
    nearest, nearest_dist = nearest_hub_for_coords(lat, lon)
    if nearest_dist <= 120.0:
        candidates = [h for h in HUBS if h != nearest]
        return rng.choice(candidates)
    best_hub = nearest
    best_score = 999.0
    for code, meta in HUBS.items():
        brg = initial_bearing_deg(lat, lon, meta["latitude"], meta["longitude"])
        diff = abs(shortest_angle_diff(brg, track_deg))
        if diff < best_score:
            best_score = diff
            best_hub = code
    return best_hub


def parse_live_opensky_agents(
    opensky_payload: dict[str, Any], rng: random.Random
) -> list[FlightAgent]:
    """Convert raw OpenSky state vectors into initialized FlightAgent objects."""
    agents: list[FlightAgent] = []
    seen_icao: set[str] = set()
    states = opensky_payload.get("states") or []

    for idx, st in enumerate(states):
        if not isinstance(st, list) or len(st) < 15:
            continue
        icao24 = str(st[0] or "").strip().lower()
        lon = st[5]
        lat = st[6]
        if not icao24 or lat is None or lon is None:
            continue
        lat_f = float(lat)
        lon_f = float(lon)
        if not (-90.0 <= lat_f <= 90.0 and -180.0 <= lon_f <= 180.0):
            continue
        if icao24 in seen_icao:
            continue
        seen_icao.add(icao24)

        callsign_raw = str(st[1] or "").strip().upper()
        callsign = callsign_raw if callsign_raw else "UNKNOWN"
        origin_country = str(st[2] or "Indonesia").strip() or "Indonesia"
        on_ground = bool(st[8])

        baro_alt = st[7]
        if baro_alt is None:
            baro_alt_f = 0.0 if on_ground else rng.uniform(7500.0, 11200.0)
        else:
            baro_alt_f = max(0.0, float(baro_alt))

        geo_alt = st[13]
        if geo_alt is None:
            geo_alt_f = baro_alt_f if on_ground else baro_alt_f + rng.uniform(40.0, 120.0)
        else:
            geo_alt_f = max(0.0, float(geo_alt))

        vel = st[9]
        if vel is None:
            vel_f = 0.0 if on_ground else rng.uniform(208.33, 250.0)
        else:
            vel_f = max(0.0, float(vel))

        track = st[10]
        track_f = float(track) % 360.0 if track is not None else rng.uniform(0.0, 360.0)

        vrate = st[11]
        vrate_f = float(vrate) if vrate is not None else 0.0

        squawk_raw = str(st[14] or "").strip()
        normal_squawk = (
            squawk_raw if (len(squawk_raw) == 4 and squawk_raw.isdigit()) else f"{rng.randint(1000, 6777):04d}"
        )

        cruise_speed_ms = rng.uniform(208.33, 250.0)  # 750 - 900 km/h
        cruise_alt_m = max(baro_alt_f, rng.uniform(8800.0, 11800.0))
        dest_hub = choose_target_hub(lat_f, lon_f, track_f, rng)

        if on_ground:
            phase = "ground"
        elif vrate_f > 2.0 and baro_alt_f < 8500.0:
            phase = "climb"
        elif vrate_f < -2.0 and baro_alt_f < 6500.0:
            phase = "descent"
        else:
            phase = "cruise"

        # Assign test anomaly scenarios to a controlled subset of live seeds
        scenario = "normal"
        if idx % 15 == 2:
            scenario = "holding"
        elif idx % 23 == 5 and not on_ground:
            scenario = "rapid_descent"
        elif idx % 29 == 7 and not on_ground:
            scenario = "squawk_7700"

        agents.append(
            FlightAgent(
                icao24=icao24,
                callsign=callsign,
                origin_country=origin_country,
                latitude=lat_f,
                longitude=lon_f,
                baro_altitude_m=baro_alt_f,
                geo_altitude_m=geo_alt_f,
                on_ground=on_ground,
                velocity_ms=vel_f,
                true_track_deg=track_f,
                vertical_rate_ms=vrate_f,
                squawk=normal_squawk,
                dest_hub=dest_hub,
                cruise_speed_ms=cruise_speed_ms,
                cruise_alt_m=cruise_alt_m,
                phase=phase,
                scenario=scenario,
                hold_turn_rate_deg=12.0 if idx % 2 == 0 else -12.0,
                normal_squawk=normal_squawk,
                is_live_seed=True,
            )
        )
    return agents


def spawn_corridor_agent(
    seq_num: int,
    used_icao: set[str],
    rng: random.Random,
    initial_progress: float = 0.0,
    forced_scenario: str | None = None,
) -> FlightAgent:
    """Create a realistic flight along one of the 5 SEA hub corridors."""
    orig_hub, dest_hub = CORRIDORS[seq_num % len(CORRIDORS)]
    orig = HUBS[orig_hub]
    dest = HUBS[dest_hub]

    while True:
        prefix = CARRIERS[seq_num % len(CARRIERS)][2]
        candidate = f"{prefix}{rng.randint(0x1000, 0xFFFF):04x}"
        if candidate not in used_icao:
            used_icao.add(candidate)
            icao24 = candidate
            break

    carrier, country, _ = CARRIERS[seq_num % len(CARRIERS)]
    callsign = f"{carrier}{rng.randint(101, 989)}"

    total_dist_km = haversine_km(
        orig["latitude"], orig["longitude"], dest["latitude"], dest["longitude"]
    )
    bearing = initial_bearing_deg(
        orig["latitude"], orig["longitude"], dest["latitude"], dest["longitude"]
    )

    # Slight lateral airway offset (+/- 2.5 deg bearing jitter at start)
    start_dist = max(5.0, min(total_dist_km - 40.0, initial_progress * total_dist_km))
    lat, lon = move_point(
        orig["latitude"],
        orig["longitude"],
        (bearing + rng.uniform(-3.0, 3.0)) % 360.0,
        start_dist,
    )
    track = initial_bearing_deg(lat, lon, dest["latitude"], dest["longitude"])

    cruise_speed_ms = rng.uniform(208.33, 250.0)  # 750 - 900 km/h
    cruise_alt_m = rng.uniform(8800.0, 11800.0)
    dist_to_dest = haversine_km(lat, lon, dest["latitude"], dest["longitude"])

    if start_dist < 120.0:
        frac = start_dist / 120.0
        alt = 400.0 + frac * (cruise_alt_m - 400.0)
        vel = 135.0 + frac * (cruise_speed_ms - 135.0)
        vrate = rng.uniform(7.5, 12.5)
        phase = "climb"
    elif dist_to_dest < 140.0:
        frac = max(0.1, dist_to_dest / 140.0)
        alt = 600.0 + frac * (cruise_alt_m - 600.0)
        vel = 125.0 + frac * (cruise_speed_ms - 125.0)
        vrate = rng.uniform(-8.5, -5.0)
        phase = "descent"
    else:
        alt = cruise_alt_m
        vel = cruise_speed_ms
        vrate = rng.uniform(-0.4, 0.4)
        phase = "cruise"

    if forced_scenario is not None:
        scenario = forced_scenario
    elif seq_num % 11 == 3:
        scenario = "holding"
    elif seq_num % 29 == 9:
        scenario = "rapid_descent"
    elif seq_num % 43 == 17:
        scenario = "squawk_7700"
    else:
        scenario = "normal"

    normal_squawk = f"{rng.randint(1000, 6777):04d}"

    return FlightAgent(
        icao24=icao24,
        callsign=callsign,
        origin_country=country,
        latitude=lat,
        longitude=lon,
        baro_altitude_m=alt,
        geo_altitude_m=alt + rng.uniform(45.0, 95.0),
        on_ground=False,
        velocity_ms=vel,
        true_track_deg=track,
        vertical_rate_ms=vrate,
        squawk=normal_squawk,
        dest_hub=dest_hub,
        cruise_speed_ms=cruise_speed_ms,
        cruise_alt_m=cruise_alt_m,
        phase=phase,
        scenario=scenario,
        hold_turn_rate_deg=12.0 if seq_num % 2 == 0 else -12.0,
        normal_squawk=normal_squawk,
        is_live_seed=False,
    )


def step_agent(agent: FlightAgent, step_seconds: int, rng: random.Random) -> None:
    """Advance aircraft state by step_seconds with realistic flight physics and anomalies."""
    agent.steps_alive += 1
    dest = HUBS[agent.dest_hub]
    dist_to_dest = haversine_km(
        agent.latitude, agent.longitude, dest["latitude"], dest["longitude"]
    )
    bearing_to_dest = initial_bearing_deg(
        agent.latitude, agent.longitude, dest["latitude"], dest["longitude"]
    )

    if agent.phase == "ground":
        # Transition ground live aircraft into takeoff after 6 steps (1 minute)
        if agent.steps_alive < 6:
            agent.velocity_ms = rng.uniform(5.0, 18.0)
            agent.baro_altitude_m = 0.0
            agent.geo_altitude_m = 8.0
            agent.vertical_rate_ms = 0.0
            dist_km = (agent.velocity_ms * step_seconds) / 1000.0
            agent.latitude, agent.longitude = move_point(
                agent.latitude, agent.longitude, agent.true_track_deg, dist_km
            )
            return
        agent.on_ground = False
        agent.phase = "climb"
        agent.velocity_ms = 130.0
        agent.vertical_rate_ms = 11.0
        agent.baro_altitude_m = 180.0
        agent.geo_altitude_m = 230.0

    # Trigger rapid descent mid-cruise
    if (
        agent.scenario == "rapid_descent"
        and agent.phase == "cruise"
        and agent.baro_altitude_m > 5500.0
        and agent.rapid_descent_steps_remaining == 0
        and agent.steps_alive >= 18
    ):
        agent.phase = "rapid_descent"
        agent.rapid_descent_steps_remaining = rng.randint(8, 12)
        agent.vertical_rate_ms = rng.uniform(-22.5, -16.8)

    # Trigger emergency squawk 7700
    if (
        agent.scenario == "squawk_7700"
        and agent.emergency_steps_remaining == 0
        and agent.steps_alive == 15
    ):
        agent.emergency_steps_remaining = rng.randint(18, 30)
        agent.squawk = "7700"
    elif agent.emergency_steps_remaining > 0:
        agent.emergency_steps_remaining -= 1
        agent.squawk = "7700"
        if agent.emergency_steps_remaining == 0:
            agent.squawk = agent.normal_squawk

    # Trigger 360-degree holding pattern inside 80km approach zone (< 6500m)
    if (
        agent.scenario == "holding"
        and agent.phase in ("cruise", "descent")
        and 22.0 <= dist_to_dest <= 62.0
        and agent.hold_steps_remaining == 0
    ):
        agent.phase = "hold"
        agent.hold_steps_remaining = rng.randint(34, 44)  # 34*12=408 deg >= 360 deg
        agent.baro_altitude_m = min(agent.baro_altitude_m, rng.uniform(2800.0, 4800.0))
        agent.vertical_rate_ms = 0.0

    if agent.phase == "hold":
        agent.hold_steps_remaining -= 1
        agent.true_track_deg = (agent.true_track_deg + agent.hold_turn_rate_deg) % 360.0
        target_speed = 132.0
        agent.velocity_ms += (target_speed - agent.velocity_ms) * 0.25
        agent.vertical_rate_ms = rng.uniform(-0.3, 0.3)
        agent.baro_altitude_m = max(1800.0, min(5800.0, agent.baro_altitude_m + agent.vertical_rate_ms * step_seconds))
        if agent.hold_steps_remaining <= 0:
            agent.phase = "descent"
            agent.scenario = "normal"

    elif agent.phase == "rapid_descent":
        agent.rapid_descent_steps_remaining -= 1
        agent.vertical_rate_ms = rng.uniform(-22.5, -16.5)
        agent.baro_altitude_m = max(1400.0, agent.baro_altitude_m + agent.vertical_rate_ms * step_seconds)
        diff = shortest_angle_diff(bearing_to_dest, agent.true_track_deg)
        agent.true_track_deg = (agent.true_track_deg + max(-5.0, min(5.0, diff))) % 360.0
        agent.velocity_ms = max(140.0, agent.velocity_ms - 2.0)
        if agent.rapid_descent_steps_remaining <= 0 or agent.baro_altitude_m <= 1600.0:
            agent.phase = "descent"
            agent.scenario = "normal"

    elif agent.phase == "climb":
        agent.vertical_rate_ms = rng.uniform(7.5, 12.5)
        agent.baro_altitude_m += agent.vertical_rate_ms * step_seconds
        agent.velocity_ms = min(agent.cruise_speed_ms, agent.velocity_ms + 3.5)
        diff = shortest_angle_diff(bearing_to_dest, agent.true_track_deg)
        agent.true_track_deg = (agent.true_track_deg + max(-4.0, min(4.0, diff))) % 360.0
        if agent.baro_altitude_m >= agent.cruise_alt_m:
            agent.baro_altitude_m = agent.cruise_alt_m
            agent.phase = "cruise"
            agent.vertical_rate_ms = 0.0

    elif agent.phase == "cruise":
        agent.vertical_rate_ms = rng.uniform(-0.4, 0.4)
        agent.baro_altitude_m = max(7500.0, agent.baro_altitude_m + agent.vertical_rate_ms * step_seconds)
        agent.velocity_ms += (agent.cruise_speed_ms - agent.velocity_ms) * 0.2
        diff = shortest_angle_diff(bearing_to_dest, agent.true_track_deg)
        agent.true_track_deg = (agent.true_track_deg + max(-3.5, min(3.5, diff))) % 360.0
        if dist_to_dest <= 135.0:
            agent.phase = "descent"

    elif agent.phase == "descent":
        agent.vertical_rate_ms = rng.uniform(-8.5, -4.8)
        agent.baro_altitude_m = max(0.0, agent.baro_altitude_m + agent.vertical_rate_ms * step_seconds)
        target_speed = 80.0 if dist_to_dest < 15.0 else 135.0
        agent.velocity_ms += (target_speed - agent.velocity_ms) * 0.15
        diff = shortest_angle_diff(bearing_to_dest, agent.true_track_deg)
        agent.true_track_deg = (agent.true_track_deg + max(-6.0, min(6.0, diff))) % 360.0
        if dist_to_dest <= 6.0 or agent.baro_altitude_m <= 120.0:
            agent.completed = True

    # Propagate coordinates
    dist_step_km = (agent.velocity_ms * step_seconds) / 1000.0
    new_lat, new_lon = move_point(
        agent.latitude, agent.longitude, agent.true_track_deg, dist_step_km
    )
    new_lat, new_lon, was_clamped = clamp_to_bbox(new_lat, new_lon)
    if was_clamped:
        agent.true_track_deg = bearing_to_dest

    agent.latitude = new_lat
    agent.longitude = new_lon
    agent.geo_altitude_m = max(0.0, agent.baro_altitude_m + rng.uniform(35.0, 95.0))


def agent_to_record(
    agent: FlightAgent, event_dt: datetime, rng: random.Random
) -> dict[str, Any]:
    """Serialize FlightAgent state into an exact PRD §8.1 telemetry record."""
    event_time_str = event_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    ingest_ts = int(event_dt.timestamp() * 1000) + rng.randint(40, 480)
    return {
        "icao24": agent.icao24,
        "callsign": agent.callsign,
        "origin_country": agent.origin_country,
        "event_time": event_time_str,
        "ingest_ts": ingest_ts,
        "latitude": round(agent.latitude, 5),
        "longitude": round(agent.longitude, 5),
        "baro_altitude_m": round(max(0.0, agent.baro_altitude_m), 2),
        "geo_altitude_m": round(max(0.0, agent.geo_altitude_m), 2),
        "on_ground": bool(agent.on_ground),
        "velocity_ms": round(max(0.0, agent.velocity_ms), 2),
        "true_track_deg": round(agent.true_track_deg % 360.0, 2),
        "vertical_rate_ms": round(agent.vertical_rate_ms, 2),
        "squawk": agent.squawk,
        "source_mode": "replay_seed",
    }


def validate_record_prd_8_1(rec: dict[str, Any]) -> None:
    """Assert strict PRD §8.1 schema compliance for a generated record."""
    if tuple(rec.keys()) != PRD_8_1_FIELDS:
        raise ValueError(f"Schema keys mismatch: {tuple(rec.keys())}")
    if not isinstance(rec["icao24"], str) or not rec["icao24"]:
        raise ValueError("Invalid icao24")
    if not (-90.0 <= rec["latitude"] <= 90.0):
        raise ValueError(f"Invalid latitude: {rec['latitude']}")
    if not (-180.0 <= rec["longitude"] <= 180.0):
        raise ValueError(f"Invalid longitude: {rec['longitude']}")
    if rec["source_mode"] != "replay_seed":
        raise ValueError(f"Invalid source_mode: {rec['source_mode']}")
    if not isinstance(rec["ingest_ts"], int):
        raise ValueError("ingest_ts must be int")


def generate_seed_jsonl(
    opensky_payload: dict[str, Any],
    output_jsonl: Path,
    target_rows: int,
    step_seconds: int,
    seed: int,
) -> dict[str, Any]:
    """Generate target_rows chronological ADS-B JSONL records atomically."""
    rng = random.Random(seed)
    base_ts = opensky_payload.get("time")
    if isinstance(base_ts, (int, float)) and base_ts > 0:
        base_dt = datetime.fromtimestamp(int(base_ts), tz=timezone.utc)
    else:
        base_dt = datetime.now(timezone.utc).replace(microsecond=0)

    live_agents = parse_live_opensky_agents(opensky_payload, rng)
    live_count = len(live_agents)
    used_icao = {a.icao24 for a in live_agents}

    # Ensure concurrent active fleet of at least 140 aircraft across the 5 SEA corridors
    active_agents: list[FlightAgent] = list(live_agents)
    corridor_seq = 0
    target_concurrent = max(145, live_count + 55)

    while len(active_agents) < target_concurrent:
        progress = rng.uniform(0.05, 0.78)
        agent = spawn_corridor_agent(
            corridor_seq, used_icao, rng, initial_progress=progress
        )
        active_agents.append(agent)
        corridor_seq += 1

    output_jsonl.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_jsonl.with_suffix(output_jsonl.suffix + ".tmp")

    rows_written = 0
    tick = 0
    holding_events = 0
    rapid_descent_events = 0
    squawk_7700_events = 0
    unique_icao_emitted: set[str] = set()

    with tmp_path.open("w", encoding="utf-8", newline="\n") as fh:
        while rows_written < target_rows:
            event_dt = base_dt + timedelta(seconds=tick * step_seconds)
            next_active: list[FlightAgent] = []

            for agent in active_agents:
                if rows_written >= target_rows:
                    break

                rec = agent_to_record(agent, event_dt, rng)
                if rows_written < 100 or rows_written % 5000 == 0:
                    validate_record_prd_8_1(rec)

                fh.write(json.dumps(rec, separators=(",", ":")) + "\n")
                rows_written += 1
                unique_icao_emitted.add(agent.icao24)

                if agent.phase == "hold":
                    holding_events += 1
                if rec["vertical_rate_ms"] < -15.0:
                    rapid_descent_events += 1
                if rec["squawk"] == "7700":
                    squawk_7700_events += 1

                step_agent(agent, step_seconds, rng)
                if not agent.completed:
                    next_active.append(agent)

            # Replenish landed flights with fresh corridor flights to maintain traffic volume
            while len(next_active) < target_concurrent:
                forced = None
                if corridor_seq % 10 == 0:
                    forced = "holding"
                elif corridor_seq % 25 == 0:
                    forced = "rapid_descent"
                elif corridor_seq % 35 == 0:
                    forced = "squawk_7700"
                new_agent = spawn_corridor_agent(
                    corridor_seq,
                    used_icao,
                    rng,
                    initial_progress=rng.uniform(0.02, 0.25),
                    forced_scenario=forced,
                )
                next_active.append(new_agent)
                corridor_seq += 1

            active_agents = next_active
            tick += 1

    os.replace(tmp_path, output_jsonl)
    file_size_mb = output_jsonl.stat().st_size / (1024.0 * 1024.0)

    return {
        "output_jsonl": str(output_jsonl),
        "rows_written": rows_written,
        "file_size_mb": round(file_size_mb, 2),
        "ticks_simulated": tick,
        "simulated_duration_min": round((tick * step_seconds) / 60.0, 1),
        "live_opensky_aircraft": live_count,
        "total_unique_aircraft": len(unique_icao_emitted),
        "holding_events": holding_events,
        "rapid_descent_events": rapid_descent_events,
        "squawk_7700_events": squawk_7700_events,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Fetch live OpenSky & Open-Meteo snapshots and build AegisFlight replay seed JSONL."
    )
    parser.add_argument(
        "--target-rows",
        type=int,
        default=210000,
        help="Exact number of ADS-B JSONL rows to generate (default: 210000, >=200000).",
    )
    parser.add_argument(
        "--step-seconds",
        type=int,
        default=10,
        help="Temporal step size between state vectors in seconds (default: 10).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/replay_seed"),
        help="Output directory for live snapshots and opensky_sea_seed.jsonl.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="PRNG seed for reproducible trajectory expansion (default: 42).",
    )
    parser.add_argument(
        "--skip-live-fetch",
        action="store_true",
        help="Reuse existing live snapshot JSON files instead of calling live APIs.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.target_rows < 200000:
        LOGGER.warning(
            "Requested --target-rows=%d is below 200,000 minimum threshold.",
            args.target_rows,
        )

    out_dir: Path = args.output_dir
    opensky_snapshot_path = out_dir / "opensky_live_snapshot.json"
    openmeteo_snapshot_path = out_dir / "openmeteo_live_snapshot.json"
    seed_jsonl_path = out_dir / "opensky_sea_seed.jsonl"

    opensky_payload = fetch_opensky_live(
        opensky_snapshot_path, skip_live_fetch=args.skip_live_fetch
    )
    openmeteo_payload = fetch_openmeteo_live(
        openmeteo_snapshot_path, skip_live_fetch=args.skip_live_fetch
    )

    stats = generate_seed_jsonl(
        opensky_payload=opensky_payload,
        output_jsonl=seed_jsonl_path,
        target_rows=args.target_rows,
        step_seconds=args.step_seconds,
        seed=args.seed,
    )

    LOGGER.info("Open-Meteo hubs captured: %s", list(openmeteo_payload["hubs"].keys()))
    LOGGER.info("Replay seed summary: %s", json.dumps(stats))
    return 0


if __name__ == "__main__":
    sys.exit(main())
