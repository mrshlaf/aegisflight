"""Benchmark 2 (PRD §11): streaming throughput, replay 1x (100 ev/s) vs 10x (1,000 ev/s).

For each rate, against the running Docker stack (Kafka + spark-streaming):

1. ``reset_stream_state.sh`` + restart the speed layer (fresh checkpoints, ``startingOffsets=latest``);
2. replay the seed for ``--duration`` seconds (default 180) with ``--preserve-timestamps``;
3. every ``--sample-every`` seconds record the consumer lag (Kafka end offsets − offsets of the
   last committed micro-batch, see ``benchmarks/stack.py``) until the backlog is drained;
4. read the per-batch log the job appends to ``data/gold/stream_batch_log.jsonl``.

Reported per rate: events sent, achieved rate, micro-batch duration (mean / median / p95 / max),
rows per batch, end-to-end latency (ingest → Silver/HBase/Gold committed), peak consumer lag and
the time to drain the backlog after the producer stopped.

    docker compose -f docker-compose.yml -f processing/streaming/docker-compose.streaming.yml up -d
    python -m benchmarks.bench_streaming          # → benchmarks/results/streaming_benchmark.{json,csv}
"""

from __future__ import annotations

import argparse
import csv
import logging
from pathlib import Path
import statistics
import sys
import time
from typing import Any, Dict, List

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from benchmarks import stack  # noqa: E402
from processing.batch.common import RESULTS_PATH, resolve, write_json_atomic  # noqa: E402

log = logging.getLogger("aegisflight.bench.streaming")

RATES = {"1x": 100.0, "10x": 1000.0}


def _p95(values: List[float]) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(0.95 * len(ordered)))]


def run_rate(label: str, rate: float, duration_s: float, bootstrap: str, sample_every: float,
             drain_timeout_s: float) -> Dict[str, Any]:
    stack.reset_and_start_stream()
    kafka = stack.KafkaOffsets(bootstrap)
    try:
        baseline = kafka.end_total()
        started = time.monotonic()
        producer = stack.start_replay(rate, bootstrap, duration_s=duration_s)
        lag_samples: List[Dict[str, float]] = []
        produced_at = None
        drained_at = None
        while True:
            now = time.monotonic() - started
            end = kafka.end_total()
            committed = stack.committed_total()
            lag = end - (baseline if committed is None else max(committed, baseline))
            lag_samples.append({"t_s": round(now, 1), "sent": end - baseline, "lag": lag})
            if produced_at is None and producer.poll() is not None:
                produced_at = now
            if produced_at is not None and lag == 0:
                drained_at = now
                break
            if produced_at is not None and now - produced_at > drain_timeout_s:
                log.warning("%s: backlog of %d events not drained %.0f s after the producer stopped",
                            label, lag, drain_timeout_s)
                break
            time.sleep(sample_every)
        sent = kafka.end_total() - baseline
    finally:
        kafka.close()

    batches = [b for b in stack.read_batch_log() if b.get("rows")]
    durations = [b["duration_s"] for b in batches]
    latency_avg = [b["e2e_latency_ms_avg"] for b in batches if b.get("e2e_latency_ms_avg") is not None]
    latency_p95 = [b["e2e_latency_ms_p95"] for b in batches if b.get("e2e_latency_ms_p95") is not None]
    rows_total = sum(b["rows"] for b in batches)
    result = {
        "label": label,
        "target_rate_eps": rate,
        "duration_s": duration_s,
        "events_sent": sent,
        "achieved_rate_eps": round(sent / produced_at, 1) if produced_at else None,
        "rows_processed": rows_total,
        "batches": len(batches),
        "avg_rows_per_batch": round(rows_total / len(batches), 1) if batches else 0,
        "batch_duration_mean_s": round(statistics.mean(durations), 3) if durations else None,
        "batch_duration_median_s": round(statistics.median(durations), 3) if durations else None,
        "batch_duration_p95_s": round(_p95(durations), 3) if durations else None,
        "batch_duration_max_s": round(max(durations), 3) if durations else None,
        "e2e_latency_avg_ms": round(statistics.mean(latency_avg)) if latency_avg else None,
        "e2e_latency_p95_max_ms": max(latency_p95) if latency_p95 else None,
        "peak_consumer_lag": max(s["lag"] for s in lag_samples),
        "drain_time_s": round(drained_at - produced_at, 1) if drained_at is not None else None,
        "lag_samples": lag_samples,
    }
    log.info("%s: %s", label, {k: v for k, v in result.items() if k != "lag_samples"})
    return result


def main(argv: List[str] = None) -> int:
    parser = argparse.ArgumentParser(description="Streaming benchmark: replay 1x vs 10x")
    parser.add_argument("--duration", type=float, default=180.0, help="Replay seconds per rate (PRD: 3 min)")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--rates", default="1x,10x", help="Comma list of 1x,10x")
    parser.add_argument("--sample-every", type=float, default=2.0)
    parser.add_argument("--drain-timeout", type=float, default=180.0)
    parser.add_argument("--results-path", default=RESULTS_PATH)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")

    runs = [run_rate(label, RATES[label], args.duration, args.bootstrap_servers, args.sample_every,
                     args.drain_timeout)
            for label in (x.strip() for x in args.rates.split(",") if x.strip())]
    results_dir = resolve(args.results_path)
    write_json_atomic(f"{results_dir}/streaming_benchmark.json", {
        "benchmark": "streaming_throughput",
        "generated_at": stack.utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"),
        "trigger_s": 10,
        "runs": runs,
    })
    columns = [k for k in runs[0] if k != "lag_samples"]
    with open(f"{results_dir}/streaming_benchmark.csv", "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(runs)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
