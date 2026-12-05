#!/bin/sh
# Run batch-layer jobs with spark-submit inside the apache/spark:3.5.3 image (Python 3.8).
#   - installs numpy (needed by pyspark.ml) and requests/python-dotenv (rebuild_silver's Open-Meteo
#     fetch reuses ingestion/) into /tmp/pydeps (no root needed)
#   - extra arguments after the job name are passed to that job
#
#   docker compose exec spark-master sh processing/batch/run_batch.sh all
#   docker compose exec spark-master sh processing/batch/run_batch.sh prescriptive_engine --kpi-source silver
#
# Jobs: rebuild_silver | batch_analytics | train_congestion_model | prescriptive_engine | all
# ("all" = batch_analytics, train_congestion_model, prescriptive_engine on the existing Silver data)
set -eu

cd /app
PYDEPS=/tmp/pydeps
export HOME=/tmp
export PYTHONPATH="${PYDEPS}:/app:${PYTHONPATH:-}"

if ! python3 -c "import numpy, requests, dotenv" >/dev/null 2>&1; then
  echo "[run_batch] installing numpy, requests, python-dotenv into ${PYDEPS} ..."
  python3 -m pip install --quiet --disable-pip-version-check --target "${PYDEPS}" numpy requests python-dotenv
fi

MASTER="${BATCH_SPARK_MASTER:-local[2]}"

submit() {
  job="$1"
  shift
  echo "[run_batch] ${job} (master=${MASTER})"
  /opt/spark/bin/spark-submit \
    --master "${MASTER}" \
    --name "AegisFlight-${job}" \
    --conf spark.driver.memory="${BATCH_DRIVER_MEMORY:-1g}" \
    --conf spark.executorEnv.PYTHONPATH="${PYTHONPATH}" \
    "/app/processing/batch/${job}.py" "$@"
}

job="${1:-all}"
[ "$#" -gt 0 ] && shift
case "${job}" in
  all)
    submit batch_analytics
    submit train_congestion_model
    submit prescriptive_engine
    ;;
  rebuild_silver | batch_analytics | train_congestion_model | prescriptive_engine)
    submit "${job}" "$@"
    ;;
  *)
    echo "unknown job: ${job}" >&2
    exit 2
    ;;
esac
