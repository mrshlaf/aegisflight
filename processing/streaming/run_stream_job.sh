#!/bin/sh
# Launch the AegisFlight speed layer inside an apache/spark:3.5.3 container.
#   - installs the optional HBase Thrift client (happybase) into /tmp/pydeps (no root needed);
#     without it the job falls back to the SQLite row-key mirror automatically
#   - spark-submit with the Kafka connector; extra args are passed to stream_job.py
#
# Used by the `spark-streaming` service (processing/streaming/docker-compose.streaming.yml):
#   docker compose -f docker-compose.yml -f processing/streaming/docker-compose.streaming.yml up -d spark-streaming
set -eu

cd /app
PYDEPS=/tmp/pydeps
export PYTHONPATH="${PYDEPS}:/app:${PYTHONPATH:-}"

if ! python3 -c "import happybase" >/dev/null 2>&1; then
  echo "[run_stream_job] installing happybase into ${PYDEPS} ..."
  python3 -m pip install --quiet --disable-pip-version-check --target "${PYDEPS}" happybase \
    || echo "[run_stream_job] WARN: happybase install failed; HBase writes will use the SQLite mirror"
fi

MASTER="${SPARK_MASTER_URL:-local[2]}"
DRIVER_HOST_OPTS=""
case "${MASTER}" in
  spark://*) DRIVER_HOST_OPTS="--conf spark.driver.host=$(hostname -i | awk '{print $1}') --conf spark.driver.bindAddress=0.0.0.0 --conf spark.cores.max=${STREAM_MAX_CORES:-1}" ;;
esac

echo "[run_stream_job] master=${MASTER} kafka=${KAFKA_INTERNAL_BOOTSTRAP_SERVERS:-kafka:29092} hbase=${HBASE_HOST:-hbase}:${HBASE_PORT:-9090} backend=${HBASE_BACKEND:-auto}"

# shellcheck disable=SC2086
exec /opt/spark/bin/spark-submit \
  --master "${MASTER}" \
  --name AegisFlight-SpeedLayer \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --conf spark.driver.memory="${STREAM_DRIVER_MEMORY:-1g}" \
  --conf spark.executorEnv.PYTHONPATH="${PYTHONPATH}" \
  --conf spark.ui.port=4040 \
  ${DRIVER_HOST_OPTS} \
  /app/processing/streaming/stream_job.py "$@"
