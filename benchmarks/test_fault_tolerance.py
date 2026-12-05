"""Benchmark 3 (PRD §11, NFR-03): kill the speed layer mid-replay, restart it, prove exactly-once.

1. ``reset_stream_state.sh`` + start ``spark-streaming`` (fresh checkpoints);
2. replay exactly ``--events`` (default 10,000) seed events with ``--preserve-timestamps``;
3. once ``--kill-after`` events are committed by Spark, ``docker kill aegis-spark-streaming``
   (SIGKILL, no graceful shutdown) while the producer keeps sending;
4. after the producer finishes, ``docker start`` the container: it resumes from
   ``checkpointLocation`` and replays the uncommitted batch with the same batch id;
5. wait until the backlog is drained, then count Silver inside the Spark image:
   rows must equal ``--events`` with 0 duplicate ``(icao24, event_time)`` keys.

    python -m benchmarks.test_fault_tolerance     # → benchmarks/results/fault_tolerance.json

As a pytest it only runs when ``AEGIS_RUN_FAULT_TOLERANCE=1`` (it needs the Docker stack).
``--count-silver`` is the in-container counting step (kept Python 3.8 compatible).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from pathlib import Path
import sys
import time
from typing import Any, Dict, List, Optional

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

log = logging.getLogger("aegisflight.bench.fault_tolerance")

SPARK_IMAGE = "apache/spark:3.5.3"
COUNT_MARKER = "SILVER_COUNT="


def count_silver(silver_path: str) -> Dict[str, int]:
    """Rows, distinct (icao24, event_time) keys and duplicates in Silver telemetry."""
    from processing.batch.common import build_spark
    from storage.parquet_schema import read_silver_telemetry

    spark = build_spark("AegisFlight-FaultToleranceCount")
    try:
        silver = read_silver_telemetry(spark, silver_path)
        rows = silver.count()
        keys = silver.select("icao24", "event_time").distinct().count()
    finally:
        spark.stop()
    return {"rows": rows, "distinct_keys": keys, "duplicates": rows - keys}


def count_silver_in_container() -> Dict[str, int]:
    from benchmarks import stack

    out = stack.sh(["docker", "run", "--rm", "-v", f"{PROJECT_ROOT}:/app", "-w", "/app", "-e", "PYTHONPATH=/app",
                    "-e", "HOME=/tmp", SPARK_IMAGE, "/opt/spark/bin/spark-submit", "--master", "local[2]",
                    "benchmarks/test_fault_tolerance.py", "--count-silver", "data/silver/telemetry"],
                   capture=True).stdout or ""
    line = next(ln for ln in out.splitlines() if ln.startswith(COUNT_MARKER))
    return json.loads(line[len(COUNT_MARKER):])


def run(events: int, kill_after: int, rate: float, bootstrap: str, drain_timeout_s: float) -> Dict[str, Any]:
    from benchmarks import stack

    stack.reset_and_start_stream()
    kafka = stack.KafkaOffsets(bootstrap)
    timeline: List[Dict[str, Any]] = []

    def mark(event: str, **extra: Any) -> None:
        timeline.append({"at": stack.utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"), "event": event, **extra})
        log.info("%s %s", event, extra)

    try:
        baseline = kafka.end_total()
        producer = stack.start_replay(rate, bootstrap, max_events=events)
        mark("replay_started", events=events, rate_eps=rate)

        committed_before_kill = 0
        while committed_before_kill < kill_after:
            committed = stack.committed_total()
            committed_before_kill = 0 if committed is None else committed - baseline
            if producer.poll() is not None and committed_before_kill < kill_after:
                raise RuntimeError("replay finished before the kill point; lower --kill-after or --rate")
            time.sleep(0.5)
        stack.sh(["docker", "kill", stack.STREAM_CONTAINER])
        killed_at = time.monotonic()
        mark("spark_killed", committed_events=committed_before_kill, sent_events=kafka.end_total() - baseline)

        producer.wait()
        mark("replay_finished", sent_events=kafka.end_total() - baseline)

        since = stack.utc_now()
        stack.sh(["docker", "start", stack.STREAM_CONTAINER])
        stack.wait_stream_ready(since)
        mark("spark_restarted")

        deadline = time.monotonic() + drain_timeout_s
        end = kafka.end_total()
        while (stack.committed_total() or baseline) < end:
            if time.monotonic() > deadline:
                raise TimeoutError("backlog not drained after restart")
            time.sleep(2)
        recovered_s = time.monotonic() - killed_at
        mark("backlog_drained", recovery_s=round(recovered_s, 1))
        sent = end - baseline
    finally:
        kafka.close()

    restore_lines = [ln for ln in (stack.sh(["docker", "logs", "--since", since.strftime("%Y-%m-%dT%H:%M:%SZ"),
                                             stack.STREAM_CONTAINER], check=False, capture=True).stdout or "").splitlines()
                     if "restored driver state" in ln]
    counts = count_silver_in_container()
    passed = counts["rows"] == events and counts["duplicates"] == 0 and sent == events
    return {
        "benchmark": "fault_tolerance",
        "generated_at": stack.utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"),
        "events_expected": events,
        "events_sent": sent,
        "silver": counts,
        "recovery_s": round(recovered_s, 1),
        "restore_log": restore_lines[:5],
        "timeline": timeline,
        "passed": passed,
    }


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Fault tolerance: kill + restart Spark mid-replay")
    parser.add_argument("--events", type=int, default=10000)
    parser.add_argument("--kill-after", type=int, default=3000, help="Committed events before the kill")
    parser.add_argument("--rate", type=float, default=250.0, help="Replay events/s (10,000 events ≈ 40 s)")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--drain-timeout", type=float, default=300.0)
    parser.add_argument("--results-path", default="benchmarks/results")
    parser.add_argument("--count-silver", metavar="PATH", default=None, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")

    if args.count_silver:
        print(COUNT_MARKER + json.dumps(count_silver(args.count_silver)), flush=True)
        return 0

    from processing.batch.common import resolve, write_json_atomic

    report = run(args.events, args.kill_after, args.rate, args.bootstrap_servers, args.drain_timeout)
    write_json_atomic(f"{resolve(args.results_path)}/fault_tolerance.json", report)
    log.info("silver=%s sent=%d passed=%s", report["silver"], report["events_sent"], report["passed"])
    return 0 if report["passed"] else 1


def test_fault_tolerance_exactly_once(tmp_path):
    import pytest

    if os.environ.get("AEGIS_RUN_FAULT_TOLERANCE") != "1":
        pytest.skip("needs the Docker stack; set AEGIS_RUN_FAULT_TOLERANCE=1")
    assert main(["--results-path", str(tmp_path)]) == 0


if __name__ == "__main__":
    raise SystemExit(main())
