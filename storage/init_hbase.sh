#!/bin/sh
# Create HBase table `aircraft_telemetry` (PRD §8.5) – idempotent.
#
#   Row key : <sha1_2(icao24)>#<icao24>#<9999999999999 - epoch_ms>
#   CF      : pos (lat, lon, alt, vel, trk, vrate, hub, dist_km, ts)
#             status (callsign, squawk, on_ground, holding, rapid_desc, emg_sqk)
#   Splits  : 16 regions on the first hex digit of the SHA-1 salt (00-0f | 10-1f | ... | f0-ff),
#             so writes from ~1,500 aircraft spread over every region from the first second
#             instead of hammering a single RegionServer (anti-hotspot).
#
# Usage (from the repo root, stack running):   sh storage/init_hbase.sh
# Inside the HBase container:                  HBASE_SHELL="hbase shell -n" sh /app/storage/init_hbase.sh
set -eu

TABLE="${HBASE_TABLE:-aircraft_telemetry}"
CONTAINER="${HBASE_CONTAINER:-aegis-hbase}"

if [ -n "${HBASE_SHELL:-}" ]; then
  run_shell() { ${HBASE_SHELL}; }
elif command -v hbase >/dev/null 2>&1; then
  run_shell() { hbase shell -n; }
else
  run_shell() { docker exec -i "${CONTAINER}" /hbase/bin/hbase shell -n; }
fi

echo "Waiting for HBase master to accept shell commands..."
attempt=1
until echo "status" | run_shell >/dev/null 2>&1; do
  if [ "${attempt}" -ge 30 ]; then
    echo "ERROR: HBase did not become ready in time" >&2
    exit 1
  fi
  attempt=$((attempt + 1))
  sleep 4
done

if echo "exists '${TABLE}'" | run_shell 2>/dev/null | grep -q "does exist"; then
  echo "Table '${TABLE}' already exists."
else
  echo "Creating table '${TABLE}' with 16 pre-split regions..."
  run_shell <<EOF
create '${TABLE}', {NAME => 'pos', VERSIONS => 1, BLOOMFILTER => 'ROW', COMPRESSION => 'NONE'}, {NAME => 'status', VERSIONS => 1, BLOOMFILTER => 'ROW', COMPRESSION => 'NONE'}, SPLITS => ['10', '20', '30', '40', '50', '60', '70', '80', '90', 'a0', 'b0', 'c0', 'd0', 'e0', 'f0']
EOF
fi

echo "describe '${TABLE}'" | run_shell
echo "list" | run_shell
