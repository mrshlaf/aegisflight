"""Benchmark 4 (PRD §11): HBase lookup latency for random ``icao24`` (narrow prefix scans).

1. Discover aircraft that really are in ``aircraft_telemetry``: short scans on random salt
   prefixes (``<sha1_2>#``) collect existing ``icao24`` values without a full-table scan.
2. Pick ``--lookups`` (default 100) of them at random (fixed ``--seed``), one untimed warm-up.
3. Time ``HBaseTelemetryStore.history(icao24, limit=20)`` — the dashboard's "last 20 positions"
   query: salted prefix + reverse timestamp → newest rows first, one narrow scan.

Run on the host against the Docker stack (needs ``pip install happybase``)::

    python -m benchmarks.bench_hbase --backend thrift        # → benchmarks/results/hbase_benchmark.{json,csv}

``--backend sqlite`` measures the row-key mirror instead (same key layout, no HBase).
"""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import logging
from pathlib import Path
import random
import statistics
import sys
import time
from typing import Any, Dict, List

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from processing.batch.common import RESULTS_PATH, resolve, write_json_atomic  # noqa: E402
from storage.hbase_writer import HBaseTelemetryStore, parse_row_key  # noqa: E402

log = logging.getLogger("aegisflight.bench.hbase")

SALTS = [f"{i:02x}" for i in range(256)]


def discover_icao24(store: HBaseTelemetryStore, wanted: int, rng: random.Random, keys_per_salt: int = 50) -> List[str]:
    """Existing aircraft ids, found by short scans on randomly ordered salt buckets."""
    found: set = set()
    for salt in rng.sample(SALTS, len(SALTS)):
        for row_key, _cells in store.backend.scan_prefix(f"{salt}#", keys_per_salt):
            found.add(parse_row_key(row_key)[1])
        if len(found) >= wanted * 3:
            break
    return sorted(found)


def percentile(sorted_values: List[float], q: float) -> float:
    """Nearest-rank percentile (q in [0, 100])."""
    rank = max(1, int(round(q / 100.0 * len(sorted_values) + 0.5)))
    return sorted_values[min(rank, len(sorted_values)) - 1]


def run(store: HBaseTelemetryStore, lookups: int, limit: int, seed: int) -> Dict[str, Any]:
    rng = random.Random(seed)
    candidates = discover_icao24(store, lookups, rng)
    if not candidates:
        raise SystemExit("aircraft_telemetry is empty: run the streaming job + a replay first")
    sample = [rng.choice(candidates) for _ in range(lookups)]
    store.history(sample[0], limit=limit)  # warm-up (connection, region locations)

    samples = []
    for icao in sample:
        started = time.perf_counter()
        rows = store.history(icao, limit=limit)
        samples.append({"icao24": icao, "latency_ms": (time.perf_counter() - started) * 1000.0, "rows": len(rows)})
    lat = sorted(s["latency_ms"] for s in samples)
    return {
        "candidates_discovered": len(candidates),
        "lookups": lookups,
        "scan_limit": limit,
        "median_ms": round(statistics.median(lat), 2),
        "p95_ms": round(percentile(lat, 95), 2),
        "p99_ms": round(percentile(lat, 99), 2),
        "mean_ms": round(statistics.mean(lat), 2),
        "min_ms": round(lat[0], 2),
        "max_ms": round(lat[-1], 2),
        "avg_rows_returned": round(statistics.mean(s["rows"] for s in samples), 2),
        "samples": samples,
    }


def main(argv: List[str] = None) -> int:
    parser = argparse.ArgumentParser(description="HBase random icao24 lookup latency (median / p95)")
    parser.add_argument("--backend", default="thrift", help="thrift | sqlite")
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--lookups", type=int, default=100)
    parser.add_argument("--limit", type=int, default=20, help="Rows per narrow scan (dashboard history)")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--results-path", default=RESULTS_PATH)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")

    with HBaseTelemetryStore(backend=args.backend, host=args.host, port=args.port) as store:
        result = run(store, args.lookups, args.limit, args.seed)
        backend = store.backend_name
    report = {
        "benchmark": "hbase_lookup_latency",
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "backend": backend,
        **{k: v for k, v in result.items() if k != "samples"},
    }
    results_dir = resolve(args.results_path)
    suffix = "" if backend == "thrift" else f"_{backend}"
    write_json_atomic(f"{results_dir}/hbase_benchmark{suffix}.json", {**report, "samples": result["samples"]})
    with open(f"{results_dir}/hbase_benchmark{suffix}.csv", "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=["icao24", "latency_ms", "rows"])
        writer.writeheader()
        for s in result["samples"]:
            writer.writerow({**s, "latency_ms": round(s["latency_ms"], 3)})
    log.info("%s lookups=%d median=%.2f ms p95=%.2f ms (rows/lookup %.1f)", backend, report["lookups"],
             report["median_ms"], report["p95_ms"], report["avg_rows_returned"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
