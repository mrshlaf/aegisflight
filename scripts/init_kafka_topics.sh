#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP_SERVER="${KAFKA_BOOTSTRAP_SERVER:-kafka:29092}"

if command -v /opt/kafka/bin/kafka-topics.sh >/dev/null 2>&1; then
  KAFKA_TOPICS_BIN="/opt/kafka/bin/kafka-topics.sh"
elif command -v kafka-topics.sh >/dev/null 2>&1; then
  KAFKA_TOPICS_BIN="kafka-topics.sh"
else
  echo "ERROR: kafka-topics.sh not found in container PATH or /opt/kafka/bin" >&2
  exit 1
fi

echo "Waiting for Kafka broker at ${BOOTSTRAP_SERVER}..."
for attempt in $(seq 1 30); do
  if "${KAFKA_TOPICS_BIN}" --bootstrap-server "${BOOTSTRAP_SERVER}" --list >/dev/null 2>&1; then
    echo "Kafka broker is reachable."
    break
  fi
  if [ "${attempt}" -eq 30 ]; then
    echo "ERROR: Kafka broker at ${BOOTSTRAP_SERVER} did not become ready in time." >&2
    exit 1
  fi
  sleep 2
done

create_topic() {
  local topic="$1"
  local partitions="$2"
  local retention_ms="$3"

  echo "Ensuring topic '${topic}' (partitions=${partitions}, retention.ms=${retention_ms})..."
  "${KAFKA_TOPICS_BIN}" \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --create \
    --if-not-exists \
    --topic "${topic}" \
    --partitions "${partitions}" \
    --replication-factor 1 \
    --config "retention.ms=${retention_ms}"
}

create_topic "flight-telemetry" 6 604800000
create_topic "airport-weather" 1 604800000
create_topic "flight-dlq" 1 1209600000

echo "Current Kafka topics:"
"${KAFKA_TOPICS_BIN}" --bootstrap-server "${BOOTSTRAP_SERVER}" --list
