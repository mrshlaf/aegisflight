"""Prescriptive Congestion Advisor (PRD §9.4) → ``data/gold/prescriptive_advice.json`` (PRD §8.6).

Per hub:
* ``active_aircraft_80km`` / ``holding_count`` – speed-layer Gold ``hub_kpi_live.parquet`` when it
  exists (``--kpi-source auto``), otherwise the latest minute of the Silver feature table;
* ``weather_severity_idx`` – Gold ``weather_latest.parquet``, otherwise the as-of Silver weather;
* ``ml_risk_prob_60m``    – the selected MLlib model (``models/congestion_model.json``) applied to
  the latest feature row of the hub;
* holding aircraft named in the actions – Gold ``anomalies_live.parquet`` (HOLDING_PATTERN rows),
  otherwise Silver holding positions of the last 30 minutes.

Score, tier and actions follow the PRD §9.4 table (``processing.batch.scoring``).

    python -m processing.batch.prescriptive_engine [--as-of 2026-12-05T20:00:00Z] [--kpi-source silver]
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
from typing import Any, Dict, List, Optional, Sequence, Tuple

from processing.batch import scoring
from processing.batch.common import (
    GOLD_PATH,
    HUBS_PATH,
    MODELS_PATH,
    SILVER_TELEMETRY_PATH,
    SILVER_WEATHER_PATH,
    build_spark,
    path_exists,
    resolve,
    write_json_atomic,
)

log = logging.getLogger("aegisflight.batch.prescriptive")

LONG_HOLDING_MIN = 15.0
WEATHER_ALERT_IDX = 0.5
MAX_NAMED_HOLDINGS = 3
SILVER_HOLDING_LOOKBACK_MIN = 30
ADVICE_FILE = "prescriptive_advice.json"


@dataclass(frozen=True)
class HoldingAircraft:
    label: str  # callsign, or icao24 when the callsign is unknown
    duration_min: float


@dataclass(frozen=True)
class HubInputs:
    hub_code: str
    active_aircraft_80km: int
    holding_count: int
    weather_severity_idx: float
    ml_risk_prob_60m: float
    holding_aircraft: Tuple[HoldingAircraft, ...] = ()
    alternate_hub: Optional[Tuple[str, float]] = None  # (hub_code, distance_km)


def recommended_actions(inputs: HubInputs, tier: str) -> List[str]:
    """Concrete operator actions for the PRD §9.4 tier, naming the aircraft concerned."""
    hub = inputs.hub_code
    holdings = sorted(inputs.holding_aircraft, key=lambda h: -h.duration_min)
    actions: List[str] = []
    if tier == scoring.TIER_CRITICAL:
        long_holds = [h for h in holdings if h.duration_min > LONG_HOLDING_MIN]
        if long_holds:
            named = ", ".join(f"{h.label} ({h.duration_min:.0f} menit)" for h in long_holds[:MAX_NAMED_HOLDINGS])
            actions.append(f"Prioritaskan pendaratan pesawat yang telah holding > 15 menit di {hub}: {named}.")
        else:
            actions.append(f"Belum ada pesawat holding > 15 menit di {hub}; pertahankan urutan pendaratan dan "
                           f"pantau antrean holding setiap menit.")
        actions.append(f"Tunda departure release rute pendek dari {hub} hingga antrean kedatangan berkurang.")
        if inputs.alternate_hub is not None:
            alt, dist = inputs.alternate_hub
            actions.append(f"Siapkan opsi diversi ke hub terdekat {alt} ({dist:.0f} km) untuk kedatangan {hub}.")
    elif tier == scoring.TIER_HOLD_ADVISORY:
        actions.append(f"Aktifkan arrival metering jarak jauh (radius >120 km) untuk kedatangan {hub}.")
        actions.append(f"Siapkan runway cadangan dan kirim peringatan dini ke gate planner {hub}.")
        for h in holdings[:MAX_NAMED_HOLDINGS]:
            actions.append(f"Pantau pesawat holding {h.label} (durasi {h.duration_min:.0f} menit) untuk eskalasi "
                           f"prioritas.")
    else:
        actions.append(f"Operasi pendaratan standar (FCFS) di {hub}; tidak diperlukan pembatasan slot.")
        if holdings:
            h = holdings[0]
            actions.append(f"Pantau pesawat holding {h.label} (durasi {h.duration_min:.0f} menit).")
    if inputs.weather_severity_idx >= WEATHER_ALERT_IDX:
        actions.append(f"Cuaca buruk di {hub} (indeks {inputs.weather_severity_idx:.2f}): terapkan separasi "
                       f"kedatangan tambahan dan siapkan prosedur pendekatan instrumen.")
    return actions


def hub_advice(inputs: HubInputs) -> Dict[str, Any]:
    """One ``hubs[]`` entry of the PRD §8.6 ``prescriptive_advice.json`` contract."""
    score = scoring.congestion_score(inputs.active_aircraft_80km, inputs.holding_count,
                                     inputs.weather_severity_idx, inputs.ml_risk_prob_60m)
    tier = scoring.tier_for(score)
    return {
        "hub_code": inputs.hub_code,
        "congestion_score": score,
        "tier": tier,
        "ml_risk_prob_60m": round(float(inputs.ml_risk_prob_60m), 2),
        "active_aircraft_80km": int(inputs.active_aircraft_80km),
        "holding_count": int(inputs.holding_count),
        "weather_severity_idx": round(float(inputs.weather_severity_idx), 2),
        "recommended_actions": recommended_actions(inputs, tier),
    }


def build_advice(generated_at: datetime, hubs: Sequence[HubInputs]) -> Dict[str, Any]:
    return {
        "generated_at": generated_at.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "hubs": [hub_advice(h) for h in hubs],
    }


def alternate_hubs(hubs) -> Dict[str, Tuple[str, float]]:
    """Nearest other hub (Haversine) per hub, for diversion planning."""
    from processing.streaming.geofence import haversine_km

    out = {}
    for h in hubs:
        others = [(o.hub_code, haversine_km(h.latitude, h.longitude, o.latitude, o.longitude))
                  for o in hubs if o.hub_code != h.hub_code]
        if others:
            out[h.hub_code] = min(others, key=lambda x: x[1])
    return out


# --------------------------------------------------------------------------------------------
# Spark side: gather inputs
# --------------------------------------------------------------------------------------------


def load_selected_model(models_path: str):
    from pyspark.ml import PipelineModel

    from processing.batch.train_congestion_model import MODEL_INDEX_FILE

    root = models_path.rstrip("/")
    with open(f"{root}/{MODEL_INDEX_FILE}", encoding="utf-8") as fh:
        index = json.load(fh)
    return index["selected_model"], PipelineModel.load(f"{root}/{index['selected_model']}")


def latest_feature_rows(table, as_of: Optional[datetime]):
    """Feature rows of the minute ``as_of`` falls in (default: the last complete minute)."""
    from pyspark.sql import functions as F

    if as_of is None:
        target = table.agg(F.max("ts")).first()[0] - 60  # the newest minute is still filling up
    else:
        target = int(as_of.timestamp()) // 60 * 60
    rows = table.where(F.col("ts") == target)
    if rows.limit(1).count() == 0:
        lo, hi = table.agg(F.min("ts"), F.max("ts")).first()
        raise ValueError(f"--as-of {as_of} is outside the Silver feature range "
                         f"{datetime.fromtimestamp(lo, tz=timezone.utc)} .. {datetime.fromtimestamp(hi, tz=timezone.utc)}")
    return rows, target


def ml_probabilities(model, rows) -> Dict[str, float]:
    scored = model.transform(rows).select("hub_code", "probability").collect()
    return {r["hub_code"]: float(r["probability"][1]) for r in scored}


def _label(callsign: Optional[str], icao24: str) -> str:
    return callsign if callsign and callsign != "UNKNOWN" else icao24


def gold_live(spark, gold: str) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, float],
                                         Optional[Dict[str, List[HoldingAircraft]]]]:
    """Speed-layer Gold snapshots that exist: (hub KPIs, weather index, holding aircraft or None) per hub."""
    from pyspark.sql import functions as F

    kpis: Dict[str, Dict[str, Any]] = {}
    weather: Dict[str, float] = {}
    holdings: Optional[Dict[str, List[HoldingAircraft]]] = None
    if path_exists(spark, f"{gold}/hub_kpi_live.parquet"):
        for r in spark.read.parquet(f"{gold}/hub_kpi_live.parquet").collect():
            kpis[r["hub_code"]] = {"active_aircraft_80km": r["active_aircraft_80km"] or 0,
                                   "holding_count": r["holding_count"] or 0}
    if path_exists(spark, f"{gold}/weather_latest.parquet"):
        for r in spark.read.parquet(f"{gold}/weather_latest.parquet").collect():
            if r["weather_severity_idx"] is not None:
                weather[r["hub_code"]] = float(r["weather_severity_idx"])
    if path_exists(spark, f"{gold}/anomalies_live.parquet"):
        holdings = {}
        live = spark.read.parquet(f"{gold}/anomalies_live.parquet").where(F.col("anomaly_type") == "HOLDING_PATTERN")
        for r in live.collect():
            holdings.setdefault(r["nearest_hub"], []).append(
                HoldingAircraft(_label(r["callsign"], r["icao24"]), float(r["holding_duration_min"] or 0.0)))
    return kpis, weather, holdings


def silver_holdings(silver, target_ts: int) -> Dict[str, List[HoldingAircraft]]:
    """Aircraft holding during minute ``target_ts``; duration = span of their holding rows in the last 30 min."""
    from pyspark.sql import functions as F

    epoch = F.unix_timestamp("event_time")
    window_end = target_ts + 60
    recent = silver.where(F.col("is_holding") & (epoch >= window_end - SILVER_HOLDING_LOOKBACK_MIN * 60)
                          & (epoch < window_end))
    rows = (
        recent.groupBy("nearest_hub", "icao24")
        .agg(F.max("callsign").alias("callsign"), ((F.max(epoch) - F.min(epoch)) / 60.0).alias("duration_min"),
             F.max(epoch).alias("last_seen"))
        .where(F.col("last_seen") >= target_ts)  # holding in the scored minute (matches holding_count)
        .collect()
    )
    out: Dict[str, List[HoldingAircraft]] = {}
    for r in rows:
        out.setdefault(r["nearest_hub"], []).append(
            HoldingAircraft(_label(r["callsign"], r["icao24"]), float(r["duration_min"])))
    return out


def _parse_iso(value: str) -> datetime:
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Prescriptive congestion advisor -> prescriptive_advice.json")
    parser.add_argument("--silver-path", default=SILVER_TELEMETRY_PATH)
    parser.add_argument("--silver-weather-path", default=SILVER_WEATHER_PATH)
    parser.add_argument("--gold-path", default=GOLD_PATH)
    parser.add_argument("--hubs-path", default=HUBS_PATH)
    parser.add_argument("--models-path", default=MODELS_PATH)
    parser.add_argument("--as-of", type=_parse_iso, default=None, help="UTC minute to score, e.g. 2026-12-05T20:00:00Z")
    parser.add_argument("--kpi-source", choices=("auto", "silver"), default="auto",
                        help="auto: speed-layer Gold live snapshots when present; silver: Silver only")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")

    from processing.batch.features import build_feature_table, load_weather
    from processing.streaming.geofence import load_hubs
    from storage.parquet_schema import read_silver_telemetry

    spark = build_spark("AegisFlight-PrescriptiveEngine")
    try:
        hubs = load_hubs(resolve(args.hubs_path))
        hub_codes = [h.hub_code for h in hubs]
        silver = read_silver_telemetry(spark, resolve(args.silver_path)).cache()
        table = build_feature_table(spark, silver, load_weather(spark, resolve(args.silver_weather_path)), hub_codes)
        rows, target_ts = latest_feature_rows(table, args.as_of)
        rows = rows.cache()
        model_name, model = load_selected_model(resolve(args.models_path))
        probs = ml_probabilities(model, rows)
        features = {r["hub_code"]: r for r in rows.collect()}

        gold = resolve(args.gold_path).rstrip("/")
        # Live snapshots describe "now": only used when scoring the latest minute.
        use_gold = args.kpi_source == "auto" and args.as_of is None
        kpis, weather, holdings = gold_live(spark, gold) if use_gold else ({}, {}, None)
        if holdings is None:
            holdings = silver_holdings(silver, target_ts)
        alternates = alternate_hubs(hubs)

        inputs = []
        for code in hub_codes:
            f = features[code]
            k = kpis.get(code, {"active_aircraft_80km": f["active_aircraft_80km"], "holding_count": f["holding_count"]})
            inputs.append(HubInputs(
                hub_code=code,
                active_aircraft_80km=int(k["active_aircraft_80km"]),
                holding_count=int(k["holding_count"]),
                weather_severity_idx=weather.get(code, float(f["weather_severity_idx"])),
                ml_risk_prob_60m=probs[code],
                holding_aircraft=tuple(holdings.get(code, [])),
                alternate_hub=alternates.get(code),
            ))
        advice = build_advice(datetime.now(timezone.utc), inputs)
        write_json_atomic(f"{gold}/{ADVICE_FILE}", advice)
        log.info("Advice for minute %s (model %s, KPIs from %s): %s",
                 datetime.fromtimestamp(target_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), model_name,
                 "gold live" if kpis else "silver",
                 [(h["hub_code"], h["congestion_score"], h["tier"], h["ml_risk_prob_60m"]) for h in advice["hubs"]])
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
