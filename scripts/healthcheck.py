#!/usr/bin/env python3
"""Healthcheck utility for AegisFlight local configuration and Docker stack."""

from __future__ import annotations

import argparse
import ast
import json
import socket
import sys
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent

EXPECTED_HUBS = {"CGK", "SIN", "KUL", "DPS", "SUB"}
EXPECTED_BBOX = {"lamin": -11.0, "lomin": 95.0, "lamax": 8.0, "lomax": 141.0}
MAX_TOTAL_MEM_MIB = 8704  # 8.5 GiB

EXPECTED_SERVICES = {
    "kafka",
    "kafka-init",
    "kafka-ui",
    "spark-master",
    "spark-worker",
    "hbase",
    "dashboard",
}

EXPECTED_INGESTION_MODULES = (
    "ingestion/opensky_producer.py",
    "ingestion/weather_producer.py",
    "ingestion/replay_producer.py",
)

EXPECTED_DATA_DIRS = (
    "data",
    "data/replay_seed",
    "data/local_sink",
    "data/silver",
    "data/gold",
)

REQUIRED_GITIGNORE_ENTRIES = (
    ".env",
    "data/replay_seed/",
    "data/local_sink/",
    "assets_minimal_blue/",
    "assets_warm_glass/",
)

REQUIRED_ENV_KEYS = (
    "OPENSKY_USERNAME",
    "OPENSKY_PASSWORD",
    "AIRSPACE_LAMIN",
    "AIRSPACE_LOMIN",
    "AIRSPACE_LAMAX",
    "AIRSPACE_LOMAX",
    "KAFKA_BOOTSTRAP_SERVERS",
    "SPARK_MASTER_URL",
    "HBASE_HOST",
    "HBASE_PORT",
    "REPLAY_SEED_PATH",
    "LOCAL_SINK_DIR",
)

STACK_ENDPOINTS = (
    ("Kafka Broker", 9092),
    ("Kafka UI", 8080),
    ("Spark Master UI", 8081),
    ("Spark Worker UI", 8082),
    ("HBase Thrift", 9090),
    ("HBase Master UI", 16010),
    ("Dashboard (Streamlit)", 8501),
)


def _parse_mem_limit_mib(value: Any) -> float:
    """Convert Docker mem_limit strings such as '1536m' or '1.5g' into MiB."""
    if value is None:
        return 0.0
    raw = str(value).strip().lower()
    if raw.endswith("g") or raw.endswith("gb"):
        num = float(raw.rstrip("gb"))
        return num * 1024.0
    if raw.endswith("m") or raw.endswith("mb"):
        num = float(raw.rstrip("mb"))
        return num
    if raw.endswith("k") or raw.endswith("kb"):
        num = float(raw.rstrip("kb"))
        return num / 1024.0
    return float(raw) / (1024.0 * 1024.0)


def _record(results: list[tuple[str, str, str]], status: str, name: str, detail: str) -> None:
    results.append((status, name, detail))


def check_hubs_config(results: list[tuple[str, str, str]]) -> None:
    """Validate config/hubs.json schema, 5 hubs, radii, and bounding box."""
    hubs_path = REPO_ROOT / "config" / "hubs.json"
    if not hubs_path.is_file():
        _record(results, "FAIL", "config/hubs.json", "File not found")
        return

    try:
        data = json.loads(hubs_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        _record(results, "FAIL", "config/hubs.json", f"Invalid JSON: {exc}")
        return

    bbox = data.get("bounding_box", {})
    if bbox != EXPECTED_BBOX:
        _record(results, "FAIL", "config/hubs.json [bbox]", f"Expected {EXPECTED_BBOX}, got {bbox}")
    else:
        _record(results, "PASS", "config/hubs.json [bbox]", "SEA bounding box valid")

    meta = data.get("metadata", {})
    if meta.get("approach_radius_km") != 80.0 or meta.get("inner_terminal_radius_km") != 30.0:
        _record(results, "FAIL", "config/hubs.json [radii]", f"Invalid metadata radii: {meta}")
    else:
        _record(results, "PASS", "config/hubs.json [radii]", "approach=80.0 km, inner=30.0 km")

    hubs = data.get("hubs", [])
    found_codes = set()
    for hub in hubs:
        code = hub.get("hub_code") or hub.get("iata")
        lat = hub.get("latitude")
        lon = hub.get("longitude")
        if not code or not isinstance(lat, (int, float)) or not isinstance(lon, (int, float)):
            _record(results, "FAIL", "config/hubs.json [hubs]", f"Malformed hub entry: {hub}")
            return
        if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
            _record(results, "FAIL", "config/hubs.json [hubs]", f"Out-of-range coords for {code}")
            return
        found_codes.add(code)

    if found_codes != EXPECTED_HUBS:
        _record(results, "FAIL", "config/hubs.json [hubs]", f"Expected {sorted(EXPECTED_HUBS)}, got {sorted(found_codes)}")
    else:
        _record(results, "PASS", "config/hubs.json [hubs]", f"All 5 hubs valid: {', '.join(sorted(found_codes))}")


def check_docker_compose(results: list[tuple[str, str, str]]) -> None:
    """Validate docker-compose.yml syntax, services, and total memory budget."""
    compose_path = REPO_ROOT / "docker-compose.yml"
    if not compose_path.is_file():
        _record(results, "FAIL", "docker-compose.yml", "File not found")
        return

    try:
        compose = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        _record(results, "FAIL", "docker-compose.yml", f"Invalid YAML: {exc}")
        return

    services = compose.get("services") if isinstance(compose, dict) else None
    if not isinstance(services, dict):
        _record(results, "FAIL", "docker-compose.yml", "Missing top-level 'services' mapping")
        return

    missing_services = sorted(EXPECTED_SERVICES - set(services.keys()))
    if missing_services:
        _record(results, "FAIL", "docker-compose.yml [services]", f"Missing services: {', '.join(missing_services)}")
    else:
        _record(results, "PASS", "docker-compose.yml [services]", f"All {len(EXPECTED_SERVICES)} services defined")

    total_mib = sum(_parse_mem_limit_mib(svc.get("mem_limit")) for svc in services.values() if isinstance(svc, dict))
    if total_mib <= 0 or total_mib > MAX_TOTAL_MEM_MIB:
        _record(
            results,
            "FAIL",
            "docker-compose.yml [mem_limit]",
            f"Total mem_limit {total_mib:.0f} MiB exceeds limit {MAX_TOTAL_MEM_MIB} MiB",
        )
    else:
        _record(
            results,
            "PASS",
            "docker-compose.yml [mem_limit]",
            f"Total mem_limit = {total_mib:.0f} MiB ({total_mib / 1024.0:.2f} GiB <= 8.50 GiB)",
        )


def check_scripts(results: list[tuple[str, str, str]]) -> None:
    """Validate scripts existence and LF line endings for shell scripts."""
    init_script = REPO_ROOT / "scripts" / "init_kafka_topics.sh"
    if not init_script.is_file():
        _record(results, "FAIL", "scripts/init_kafka_topics.sh", "File not found")
    else:
        raw_bytes = init_script.read_bytes()
        if b"\r\n" in raw_bytes:
            _record(results, "FAIL", "scripts/init_kafka_topics.sh [LF]", "Contains CRLF line endings")
        else:
            text = raw_bytes.decode("utf-8")
            topics_ok = all(t in text for t in ("flight-telemetry", "airport-weather", "flight-dlq"))
            if topics_ok and "--if-not-exists" in text:
                _record(results, "PASS", "scripts/init_kafka_topics.sh", "LF line endings & 3 idempotent topics verified")
            else:
                _record(results, "FAIL", "scripts/init_kafka_topics.sh", "Missing expected topics or --if-not-exists")

    self_script = REPO_ROOT / "scripts" / "healthcheck.py"
    if self_script.is_file():
        _record(results, "PASS", "scripts/healthcheck.py", "Present")
    else:
        _record(results, "FAIL", "scripts/healthcheck.py", "File not found")


def check_repo_configs(results: list[tuple[str, str, str]]) -> None:
    """Validate .env.example, .gitignore, and requirements.txt."""
    env_example = REPO_ROOT / ".env.example"
    if not env_example.is_file():
        _record(results, "FAIL", ".env.example", "File not found")
    else:
        env_text = env_example.read_text(encoding="utf-8")
        missing_keys = [k for k in REQUIRED_ENV_KEYS if f"{k}=" not in env_text]
        if missing_keys:
            _record(results, "FAIL", ".env.example", f"Missing keys: {', '.join(missing_keys)}")
        else:
            _record(results, "PASS", ".env.example", "All required configuration keys present")

    gitignore = REPO_ROOT / ".gitignore"
    if not gitignore.is_file():
        _record(results, "FAIL", ".gitignore", "File not found")
    else:
        gi_lines = {line.strip() for line in gitignore.read_text(encoding="utf-8").splitlines()}
        missing_gi = [entry for entry in REQUIRED_GITIGNORE_ENTRIES if entry not in gi_lines]
        if missing_gi:
            _record(results, "FAIL", ".gitignore", f"Missing entries: {', '.join(missing_gi)}")
        else:
            _record(results, "PASS", ".gitignore", "All required ignore rules present")

    req_path = REPO_ROOT / "requirements.txt"
    if not req_path.is_file():
        _record(results, "FAIL", "requirements.txt", "File not found")
    else:
        req_text = req_path.read_text(encoding="utf-8").lower()
        required_pkgs = ("requests", "python-dotenv", "kafka-python-ng", "pyyaml", "pytest")
        missing_pkgs = [pkg for pkg in required_pkgs if pkg not in req_text]
        if missing_pkgs:
            _record(results, "FAIL", "requirements.txt", f"Missing packages: {', '.join(missing_pkgs)}")
        else:
            _record(results, "PASS", "requirements.txt", "Core dependencies verified")


def check_ingestion_and_data(results: list[tuple[str, str, str]], strict: bool) -> None:
    """Check ingestion modules and data directories."""
    ingestion_dir = REPO_ROOT / "ingestion"
    if not ingestion_dir.is_dir():
        _record(results, "FAIL", "ingestion/", "Directory not found")
    else:
        _record(results, "PASS", "ingestion/", "Directory exists")

    for rel_path in EXPECTED_INGESTION_MODULES:
        mod_path = REPO_ROOT / rel_path
        if not mod_path.is_file():
            status = "FAIL" if strict else "WARN"
            _record(results, status, rel_path, "Module not present yet")
            continue
        try:
            ast.parse(mod_path.read_text(encoding="utf-8"), filename=str(mod_path))
            _record(results, "PASS", rel_path, "Present and valid Python syntax")
        except SyntaxError as exc:
            _record(results, "FAIL", rel_path, f"Syntax error: {exc}")

    for rel_dir in EXPECTED_DATA_DIRS:
        dir_path = REPO_ROOT / rel_dir
        if dir_path.is_dir():
            _record(results, "PASS", f"{rel_dir}/", "Directory exists")
        else:
            status = "FAIL" if strict else "WARN"
            _record(results, status, f"{rel_dir}/", "Runtime directory not created yet")


def run_local_checks(strict: bool) -> int:
    """Run local configuration and repository structure checks."""
    results: list[tuple[str, str, str]] = []
    check_hubs_config(results)
    check_docker_compose(results)
    check_scripts(results)
    check_repo_configs(results)
    check_ingestion_and_data(results, strict=strict)

    print("AegisFlight Healthcheck (--local)")
    print("-" * 72)
    fail_count = 0
    warn_count = 0
    for status, name, detail in results:
        if status == "FAIL":
            fail_count += 1
        elif status == "WARN":
            warn_count += 1
        print(f"[{status:4s}] {name:<34s} {detail}")
    print("-" * 72)
    print(f"Summary: {len(results)} checks | FAIL={fail_count} | WARN={warn_count}")
    return 1 if fail_count > 0 else 0


def run_stack_checks(host: str, timeout: float) -> int:
    """Check TCP connectivity for all AegisFlight Docker stack services."""
    print(f"AegisFlight Healthcheck (--stack, host={host}, timeout={timeout:.1f}s)")
    print("-" * 72)
    fail_count = 0
    for service_name, port in STACK_ENDPOINTS:
        try:
            with socket.create_connection((host, port), timeout=timeout):
                print(f"[PASS] {service_name:<26s} {host}:{port} reachable")
        except OSError as exc:
            fail_count += 1
            print(f"[FAIL] {service_name:<26s} {host}:{port} unreachable ({exc})")
    print("-" * 72)
    print(f"Summary: {len(STACK_ENDPOINTS)} endpoints | FAIL={fail_count}")
    return 1 if fail_count > 0 else 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="AegisFlight infrastructure & stack healthcheck")
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--local",
        action="store_true",
        help="Validate local config files, docker-compose.yml, scripts, ingestion, and data dirs",
    )
    mode_group.add_argument(
        "--stack",
        action="store_true",
        help="Check live TCP ports for Kafka, Spark, HBase, Kafka UI, and Dashboard (default)",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="In --local mode, treat missing ingestion modules or runtime data dirs as FAIL",
    )
    parser.add_argument("--host", default="127.0.0.1", help="Target host for --stack TCP checks")
    parser.add_argument("--timeout", type=float, default=2.0, help="Socket timeout in seconds for --stack")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.local:
        return run_local_checks(strict=args.strict)
    return run_stack_checks(host=args.host, timeout=args.timeout)


if __name__ == "__main__":
    sys.exit(main())
