"""Haversine geofencing for the 5 SEA hubs (PRD §2.2, §9.1, FR-05).

Two implementations of the same formula live here:

* plain Python (``haversine_km``, ``nearest_hub``) used by unit tests and the driver-side state;
* Spark Column expressions (``add_geofence_columns``) that run on executors via a broadcast join
  against ``config/hubs.json``.

The module imports pyspark lazily so the pure-Python half can be tested without a JVM.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import math
from pathlib import Path
from typing import TYPE_CHECKING, Any, Iterable

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import Column, DataFrame, SparkSession

EARTH_RADIUS_KM = 6371.0
APPROACH_RADIUS_KM = 80.0
ENROUTE_REGION = "ENROUTE"

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_HUBS_PATH = PROJECT_ROOT / "config" / "hubs.json"

# Fallback copy of config/hubs.json so the job never starts without hubs (PRD §2.2).
_FALLBACK_HUBS: tuple[tuple[str, float, float], ...] = (
    ("CGK", -6.125556, 106.655833),
    ("SIN", 1.350189, 103.994433),
    ("KUL", 2.745578, 101.709917),
    ("DPS", -8.748169, 115.167172),
    ("SUB", -7.379831, 112.786858),
)


@dataclass(frozen=True)
class Hub:
    hub_code: str
    latitude: float
    longitude: float
    approach_radius_km: float = APPROACH_RADIUS_KM


def load_hubs(path: Path | str | None = None) -> list[Hub]:
    """Load hub coordinates from config/hubs.json (list or dict layout), falling back to PRD values."""
    target = Path(path) if path else DEFAULT_HUBS_PATH
    hubs: list[Hub] = []
    try:
        data: Any = json.loads(target.read_text(encoding="utf-8"))
        raw = data.get("hubs", data) if isinstance(data, dict) else data
        items = raw.items() if isinstance(raw, dict) else ((None, item) for item in raw)
        for code_hint, item in items:
            if not isinstance(item, dict):
                continue
            code = str(item.get("hub_code") or item.get("iata") or code_hint or "").strip().upper()
            if not code:
                continue
            hubs.append(
                Hub(
                    hub_code=code,
                    latitude=float(item["latitude"]),
                    longitude=float(item["longitude"]),
                    approach_radius_km=float(item.get("approach_radius_km", APPROACH_RADIUS_KM)),
                )
            )
    except (OSError, ValueError, TypeError, KeyError):
        hubs = []
    if not hubs:
        hubs = [Hub(code, lat, lon) for code, lat, lon in _FALLBACK_HUBS]
    return hubs


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in km (PRD §9.1, R = 6371 km)."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlmb = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlmb / 2.0) ** 2
    return 2.0 * EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(a)))


def nearest_hub(lat: float, lon: float, hubs: Iterable[Hub]) -> tuple[str, float, bool]:
    """Return (nearest_hub, distance_km, in_approach_zone) for one position."""
    best_code = ""
    best_dist = float("inf")
    best_radius = APPROACH_RADIUS_KM
    for hub in hubs:
        dist = haversine_km(lat, lon, hub.latitude, hub.longitude)
        if dist < best_dist:
            best_code, best_dist, best_radius = hub.hub_code, dist, hub.approach_radius_km
    return best_code, best_dist, best_dist <= best_radius


def region_for(nearest: str, in_approach_zone: bool) -> str:
    """Silver partition value: the hub code inside the 80 km zone, otherwise ENROUTE."""
    return nearest if in_approach_zone and nearest else ENROUTE_REGION


# --------------------------------------------------------------------------------------------
# Spark implementation
# --------------------------------------------------------------------------------------------


def haversine_km_col(lat1: "Column", lon1: "Column", lat2: "Column", lon2: "Column") -> "Column":
    """Spark Column version of ``haversine_km`` (no Python UDF, runs inside the JVM)."""
    from pyspark.sql import functions as F

    dphi = F.radians(lat2 - lat1)
    dlmb = F.radians(lon2 - lon1)
    a = F.pow(F.sin(dphi / 2.0), 2) + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.pow(
        F.sin(dlmb / 2.0), 2
    )
    return F.lit(2.0 * EARTH_RADIUS_KM) * F.asin(F.least(F.lit(1.0), F.sqrt(a)))


def hubs_dataframe(spark: "SparkSession", hubs: Iterable[Hub]) -> "DataFrame":
    """Small dimension table of hubs, meant to be broadcast to every executor."""
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    schema = StructType(
        [
            StructField("hub_code", StringType(), False),
            StructField("hub_lat", DoubleType(), False),
            StructField("hub_lon", DoubleType(), False),
            StructField("hub_radius_km", DoubleType(), False),
        ]
    )
    rows = [(h.hub_code, h.latitude, h.longitude, h.approach_radius_km) for h in hubs]
    return spark.createDataFrame(rows, schema)


def add_geofence_columns(df: "DataFrame", hubs_df: "DataFrame", row_id_col: str = "_rid") -> "DataFrame":
    """Append nearest_hub, distance_km, in_approach_zone and region via a broadcast join.

    Every aircraft row is paired with the 5 broadcast hubs (BroadcastNestedLoopJoin, the hub side is
    shipped once to each executor), the Haversine distance is computed as a native expression, and
    the closest hub per row is kept with a ``row_number()`` window. The row id is generated once in
    a single lineage branch, so it stays consistent for the whole plan.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    original_cols = df.columns
    paired = (
        df.withColumn(row_id_col, F.monotonically_increasing_id())
        .crossJoin(F.broadcast(hubs_df))
        .withColumn(
            "_dist", haversine_km_col(F.col("latitude"), F.col("longitude"), F.col("hub_lat"), F.col("hub_lon"))
        )
    )
    closest_first = Window.partitionBy(row_id_col).orderBy(F.col("_dist").asc(), F.col("hub_code").asc())
    return (
        paired.withColumn("_rank", F.row_number().over(closest_first))
        .where(F.col("_rank") == 1)
        .select(
            *original_cols,
            F.col("hub_code").alias("nearest_hub"),
            F.round(F.col("_dist"), 3).alias("distance_km"),
            (F.col("_dist") <= F.col("hub_radius_km")).alias("in_approach_zone"),
        )
        .withColumn(
            "region",
            F.when(F.col("in_approach_zone"), F.col("nearest_hub")).otherwise(F.lit(ENROUTE_REGION)),
        )
    )
