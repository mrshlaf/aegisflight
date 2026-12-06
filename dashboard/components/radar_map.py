"""PyDeck 3D radar: aircraft at altitude, 80/30 km geofence rings, approach arcs, hub congestion
columns and the HBase trajectory of the selected aircraft (FR-12 view 1)."""

from __future__ import annotations

import math
from typing import Any

import pandas as pd
import pydeck as pdk

from dashboard.components.theme import STATUS_RGB, STATUS_LABELS, TIER_COLORS, TIER_LABELS, advice_tier, fmt_time

EARTH_RADIUS_KM = 6371.0
SEA_VIEW = {"latitude": -4.1, "longitude": 109.0, "zoom": 4.95, "pitch": 50, "bearing": -10}
HUB_ZOOM = 7.4


def _hex_rgb(hex_color: str, alpha: int = 255) -> list[int]:
    h = hex_color.lstrip("#")
    return [int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16), alpha]


def ring(lat: float, lon: float, radius_km: float, points: int = 96) -> list[list[float]]:
    lat1, lon1 = math.radians(lat), math.radians(lon)
    d = radius_km / EARTH_RADIUS_KM
    out = []
    for i in range(points + 1):
        brg = 2 * math.pi * i / points
        lat2 = math.asin(math.sin(lat1) * math.cos(d) + math.cos(lat1) * math.sin(d) * math.cos(brg))
        lon2 = lon1 + math.atan2(math.sin(brg) * math.sin(d) * math.cos(lat1),
                                 math.cos(d) - math.sin(lat1) * math.sin(lat2))
        out.append([math.degrees(lon2), math.degrees(lat2)])
    return out


def aircraft_status(row: dict[str, Any]) -> str:
    if row.get("is_emergency_squawk"):
        return "emergency"
    if row.get("is_rapid_descent"):
        return "rapid_descent"
    if row.get("is_holding"):
        return "holding"
    if row.get("on_ground"):
        return "ground"
    if row.get("in_approach_zone"):
        return "approach"
    return "enroute"


def _clean(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.isoformat()
    return value


def _num(value: Any, digits: int = 0, unit: str = "") -> str:
    value = _clean(value)
    if value is None:
        return "–"
    return f"{value:,.{digits}f}{unit}"


def aircraft_records(aircraft: pd.DataFrame, alt_exaggeration: float) -> list[dict[str, Any]]:
    records = []
    for row in aircraft.to_dict("records"):
        row = {k: _clean(v) for k, v in row.items()}
        status = aircraft_status(row)
        alt = row.get("baro_altitude_m") or 0.0
        z = 0.0 if row.get("on_ground") else max(alt, 0.0) * alt_exaggeration
        callsign = row.get("callsign") or "UNKNOWN"
        row.update(
            status=status,
            color=STATUS_RGB[status] + [235],
            position=[row["longitude"], row["latitude"], z],
            ground=[row["longitude"], row["latitude"], 0.0],
            t1=f"{callsign} · {row['icao24']}",
            t2=STATUS_LABELS[status],
            t3=(f"Alt {_num(alt, 0, ' m')} · GS {_num(row.get('velocity_ms'), 0, ' m/s')} · "
                f"Trk {_num(row.get('true_track_deg'), 0, '°')} · V/S {_num(row.get('vertical_rate_ms'), 1, ' m/s')}"),
            t4=(f"Squawk {row.get('squawk') or '–'} · nearest {row.get('nearest_hub') or '–'} "
                f"{_num(row.get('distance_km'), 1, ' km')} · click for HBase trajectory"),
        )
        records.append(row)
    return records


def build_radar(aircraft: pd.DataFrame, hubs: list[dict[str, Any]], advice: dict[str, dict[str, Any]],
                kpis: dict[str, dict[str, Any]], hub_filter: str = "ALL", trail: list[dict[str, Any]] | None = None,
                alt_exaggeration: float = 10.0, show_arcs: bool = True, show_stems: bool = True,
                show_geofence: bool = True) -> pdk.Deck:
    hub_index = {h["hub_code"]: h for h in hubs}
    layers: list[pdk.Layer] = []
    zoomed = hub_filter != "ALL" and hub_filter in hub_index
    scale = 0.25 if zoomed else 1.0
    alt_exaggeration *= scale
    column_m = 2600.0 * scale

    hub_rows = []
    for h in hubs:
        code = h["hub_code"]
        a = advice.get(code, {})
        k = kpis.get(code, {})
        tier = advice_tier(a)
        score = a.get("congestion_score")
        hub_rows.append(
            {
                "hub_code": code,
                "position": [h["longitude"], h["latitude"]],
                "ring80": ring(h["latitude"], h["longitude"], h.get("approach_radius_km", 80.0)),
                "ring30": ring(h["latitude"], h["longitude"], h.get("inner_terminal_radius_km", 30.0)),
                "elevation": max(float(score or 0), 2.0) * column_m,
                "color": _hex_rgb(TIER_COLORS.get(tier, "#8a9bb8"), 210),
                "label": f"{code} {score if score is not None else '–'}",
                "label_pos": [h["longitude"], h["latitude"], max(float(score or 0), 2.0) * column_m + 18000.0 * scale],
                "t1": f"{code} · {h.get('name', '')}",
                "t2": f"Congestion score {score if score is not None else '–'} ({TIER_LABELS[tier]})",
                "t3": f"Active in 80 km: {k.get('active_aircraft_80km', '–')} · holding {k.get('holding_count', '–')}",
                "t4": "",
            }
        )

    if show_geofence:
        layers.append(pdk.Layer(
            "PolygonLayer", id="geofence-80", data=hub_rows, get_polygon="ring80",
            get_fill_color=[59, 140, 255, 26], get_line_color=[59, 140, 255, 170],
            line_width_min_pixels=1.2, stroked=True, filled=True, pickable=False,
        ))
        layers.append(pdk.Layer(
            "PathLayer", id="geofence-30", data=hub_rows, get_path="ring30",
            get_color=[127, 178, 255, 120], width_min_pixels=1, pickable=False,
        ))

    layers.append(pdk.Layer(
        "ColumnLayer", id="hub-columns", data=hub_rows, get_position="position", get_elevation="elevation",
        elevation_scale=1, radius=9000 * (0.3 if zoomed else 1.0), get_fill_color="color", extruded=True,
        pickable=True, auto_highlight=True,
    ))

    records = aircraft_records(aircraft, alt_exaggeration) if not aircraft.empty else []
    in_zone = [r for r in records if r.get("in_approach_zone") and not r.get("on_ground")
               and r.get("nearest_hub") in hub_index]
    for r in in_zone:
        hub = hub_index[r["nearest_hub"]]
        r["hub_position"] = [hub["longitude"], hub["latitude"], 0.0]

    if show_stems and records:
        layers.append(pdk.Layer(
            "LineLayer", id="altitude-stems", data=records, get_source_position="ground",
            get_target_position="position", get_color=[127, 178, 255, 55], get_width=1, pickable=False,
        ))
    if show_arcs and in_zone:
        layers.append(pdk.Layer(
            "ArcLayer", id="approach-arcs", data=in_zone, get_source_position="position",
            get_target_position="hub_position", get_source_color="color", get_target_color=[59, 140, 255, 160],
            get_width=1.6, get_height=0.25, pickable=False,
        ))

    if trail:
        path = [[p["longitude"], p["latitude"], (p.get("baro_altitude_m") or 0.0) * alt_exaggeration]
                for p in reversed(trail) if p.get("longitude") is not None and p.get("latitude") is not None]
        if len(path) >= 2:
            layers.append(pdk.Layer(
                "PathLayer", id="hbase-trail", data=[{"path": path}],
                get_path="path", get_color=[255, 255, 255, 230], width_min_pixels=3, pickable=False,
            ))
            layers.append(pdk.Layer(
                "ScatterplotLayer", id="hbase-trail-points",
                data=[{"position": p} for p in path], get_position="position",
                get_fill_color=[255, 255, 255, 200], get_radius=1200, radius_min_pixels=2, pickable=False,
            ))

    layers.append(pdk.Layer(
        "ScatterplotLayer", id="aircraft", data=records, get_position="position", get_fill_color="color",
        get_line_color=[7, 11, 20, 255], line_width_min_pixels=0.5, stroked=True, get_radius=2600,
        radius_min_pixels=3.2, radius_max_pixels=11, pickable=True, auto_highlight=True,
    ))
    layers.append(pdk.Layer(
        "TextLayer", id="hub-labels", data=hub_rows, get_position="label_pos", get_text="label",
        get_color=[232, 238, 248, 255], get_size=14, get_alignment_baseline="'bottom'",
        font_weight=700, billboard=True, pickable=False,
    ))

    if hub_filter != "ALL" and hub_filter in hub_index:
        h = hub_index[hub_filter]
        view = pdk.ViewState(latitude=h["latitude"], longitude=h["longitude"], zoom=HUB_ZOOM, pitch=52, bearing=-15)
    else:
        view = pdk.ViewState(**SEA_VIEW)

    return pdk.Deck(
        layers=layers,
        initial_view_state=view,
        map_provider="carto",
        map_style=pdk.map_styles.CARTO_DARK,
        tooltip={"html": "<b>{t1}</b><br/>{t2}<br/>{t3}<br/><span style='color:#8a9bb8'>{t4}</span>", "style": {"backgroundColor": "#0e1626", "color": "#e8eef8",
                                            "fontSize": "12px", "border": "1px solid #1c2a44"}},
    )


def legend_html() -> str:
    items = []
    for key in ("enroute", "approach", "holding", "rapid_descent", "emergency", "ground"):
        r, g, b = STATUS_RGB[key]
        items.append(f'<span><span class="af-dot" style="background:rgb({r},{g},{b})"></span>{STATUS_LABELS[key]}</span>')
    items.append('<span>Hub column height = congestion score · rings = 80 km / 30 km</span>')
    return '<div class="af-legend">' + "".join(items) + "</div>"


def last_seen_note(aircraft: pd.DataFrame) -> str:
    if aircraft.empty or "last_seen" not in aircraft.columns:
        return "no aircraft in the live snapshot"
    return f"positions up to {fmt_time(aircraft['last_seen'].max().to_pydatetime())}"
