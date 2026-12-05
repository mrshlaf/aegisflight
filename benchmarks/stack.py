"""Docker-stack helpers shared by the streaming and fault-tolerance benchmarks.

Consumer lag of the Spark ``telemetry`` query = Kafka end offsets − offsets of the last
*committed* micro-batch (``checkpoints/aegisflight/telemetry/{offsets,commits}/<batch_id>``).
Structured Streaming keeps its offsets in the checkpoint, not in a Kafka consumer group, so this
is the only exact measure of how far the speed layer is behind.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import subprocess
import sys
import time
from typing import Any, Dict, List, Optional

PROJECT_ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ["docker", "compose", "-f", "docker-compose.yml", "-f", "processing/streaming/docker-compose.streaming.yml"]
STREAM_CONTAINER = "aegis-spark-streaming"
TELEMETRY_TOPIC = "flight-telemetry"
CHECKPOINT_TELEMETRY = PROJECT_ROOT / "checkpoints" / "aegisflight" / "telemetry"
BATCH_LOG = PROJECT_ROOT / "data" / "gold" / "stream_batch_log.jsonl"
READY_LOG_LINE = "Started queries"

log = logging.getLogger("aegisflight.bench.stack")


def sh(cmd: List[str], check: bool = True, capture: bool = False) -> subprocess.CompletedProcess:
    log.info("$ %s", " ".join(cmd))
    return subprocess.run(cmd, cwd=str(PROJECT_ROOT), check=check, text=True,
                          stdout=subprocess.PIPE if capture else None, stderr=subprocess.STDOUT if capture else None)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def reset_and_start_stream(ready_timeout_s: float = 600.0) -> None:
    """Clean checkpoints/Silver/Gold, (re)start the streaming container, wait for its queries."""
    sh(["sh", "processing/streaming/reset_stream_state.sh"])
    since = utc_now()
    sh(COMPOSE + ["up", "-d", "spark-streaming"])
    wait_stream_ready(since, ready_timeout_s)


def wait_stream_ready(since: datetime, timeout_s: float = 600.0) -> None:
    """Block until the streaming driver logs that its queries started (after ``since``)."""
    deadline = time.monotonic() + timeout_s
    stamp = since.strftime("%Y-%m-%dT%H:%M:%SZ")
    while time.monotonic() < deadline:
        out = sh(["docker", "logs", "--since", stamp, STREAM_CONTAINER], check=False, capture=True).stdout or ""
        if READY_LOG_LINE in out:
            return
        time.sleep(3)
    raise TimeoutError(f"{STREAM_CONTAINER} did not log '{READY_LOG_LINE}' within {timeout_s:.0f} s")


class KafkaOffsets:
    def __init__(self, bootstrap_servers: str, topic: str = TELEMETRY_TOPIC) -> None:
        from kafka import KafkaConsumer, TopicPartition

        self.topic = topic
        self._consumer = KafkaConsumer(bootstrap_servers=bootstrap_servers, enable_auto_commit=False)
        partitions = self._consumer.partitions_for_topic(topic) or set()
        if not partitions:
            raise RuntimeError(f"Kafka topic {topic} not found at {bootstrap_servers}")
        self._partitions = [TopicPartition(topic, p) for p in sorted(partitions)]

    def end_total(self) -> int:
        return int(sum(self._consumer.end_offsets(self._partitions).values()))

    def close(self) -> None:
        self._consumer.close()


def _batch_ids(directory: Path) -> List[int]:
    if not directory.is_dir():
        return []
    return sorted(int(p.name) for p in directory.iterdir() if p.name.isdigit())


def committed_total(topic: str = TELEMETRY_TOPIC, checkpoint: Path = CHECKPOINT_TELEMETRY) -> Optional[int]:
    """Sum of the end offsets of the last committed micro-batch, or None before the first commit."""
    commits = _batch_ids(checkpoint / "commits")
    if not commits:
        return None
    lines = (checkpoint / "offsets" / str(commits[-1])).read_text(encoding="utf-8").strip().splitlines()
    offsets = json.loads(lines[-1])  # line 1: version, line 2: batch metadata, line 3: source offsets
    return int(sum(int(v) for v in offsets.get(topic, {}).values()))


def start_replay(rate: float, bootstrap_servers: str, duration_s: Optional[float] = None,
                 max_events: Optional[int] = None) -> subprocess.Popen:
    """Replay producer subprocess; always ``--preserve-timestamps`` (see processing/streaming/README.md)."""
    cmd = [sys.executable, "-m", "ingestion.replay_producer", "--rate", str(rate), "--preserve-timestamps",
           "--bootstrap-servers", bootstrap_servers]
    if duration_s is not None:
        cmd += ["--duration-seconds", str(duration_s)]
    if max_events is not None:
        cmd += ["--max-events", str(max_events)]
    log.info("$ %s", " ".join(cmd))
    return subprocess.Popen(cmd, cwd=str(PROJECT_ROOT))


def read_batch_log(query: str = "telemetry") -> List[Dict[str, Any]]:
    if not BATCH_LOG.is_file():
        return []
    rows = []
    for line in BATCH_LOG.read_text(encoding="utf-8").splitlines():
        if line.strip():
            entry = json.loads(line)
            if entry.get("query") == query:
                rows.append(entry)
    return rows
