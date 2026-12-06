# Serving Layer & 3D Dashboard

Owner: **David Alexander** · PRD FR-12, NFR-05 (layers 4 and 5)

```
Gold (speed layer)                    Gold (batch layer)                    HBase aircraft_telemetry
hub_kpi_live · anomalies_live         prescriptive_advice.json              <salt>#<icao24>#<reverse_ts>
aircraft_live · weather_latest        hourly_hub_stats                      prefix scan, limit N
pipeline_metrics.json                 weather_holding_corr / _windows
stream_batch_log.jsonl                benchmarks/results/*.json|png
          │                                     │                                   │
          └──────────────── serving/serving_repo.py ───────── serving/hbase_client.py ┘
                             path guard (Gold, benchmarks/results, config only)
                                              │
                          dashboard/app.py  (Streamlit + PyDeck, :8501)
          Live 3D Airspace Radar · Anomaly Feed & Aircraft Lookup · Prescriptive Runway Advisor
                                  · Pipeline Health & Benchmarks
```

## Files

| File | What it does |
| :--- | :--- |
| `serving/serving_repo.py` | The dashboard's only data access. Every path goes through `_guard`; anything outside `data/gold`, `benchmarks/results` and `config` raises `ServingPathError` (NFR-05 "0 raw scan"). Gold snapshot reads retry and fall back to the last good frame during the rename swap. |
| `serving/hbase_client.py` | icao24 history as a narrow prefix scan with a limit, over a happybase connection pool; falls back to the SQLite mirror with the same row keys when Thrift is down. |
| `dashboard/app.py` | Four tabs. Live parts are `st.fragment(run_every=…)` (5 s default), reads are `st.cache_data(ttl=5)`, every rerun's script time goes to `logs/dashboard_render.log`. |
| `dashboard/components/radar_map.py` | PyDeck layers: aircraft at altitude (×10), altitude stems, approach arcs to the nearest hub, 80/30 km geofence rings, hub columns sized by congestion score, HBase trail of the selected aircraft. |
| `dashboard/components/anomaly_panel.py` | Live anomaly table and the HBase lookup view (row prefix, latency, trajectory map, altitude profile). |
| `dashboard/components/prescriptive_panel.py` | Score gauges, score breakdown by PRD §9.4 term, recommended actions, hourly profile, weather vs holding heatmap and scatter. |
| `dashboard/components/benchmark_view.py` | Pipeline metrics, micro-batch log chart, DLQ by reason, the four PRD §11 benchmarks and the MLlib metrics. |
| `serving/docker-compose.runtime.yml` | Override for the full demo: `data/` and `checkpoints/` on named volumes, `producers` and `advisor` services. |
| `tests/test_serving.py` | Path guard, Gold reads, snapshot-swap fallback, `aircraft_live` rows, HBase lookup via the mirror, radar deck layers. |

`aircraft_live.parquet` is a Gold snapshot added to the speed layer for the radar (`AirspaceState.live_aircraft()` in
`processing/streaming/anomaly_detector.py`, schema in `storage/parquet_schema.py`): the original contract had hub KPIs and
anomalies but no position per aircraft.

The console uses a light, square-edged interface with dark radar and trajectory maps. Hub cards are
blue for NORMAL, amber for HOLD ADVISORY and red for CRITICAL; missing advice is neutral NO DATA,
not NORMAL. Unknown tiers are neutral UNKNOWN. Labels and scores remain visible alongside colors.
The header's LIVE/STALE/NO DATA text follows Auto refresh and the selected interval (LIVE means
pipeline metrics are less than 60 seconds old). Hub chart colors stay consistent when filtering;
a hub without advice shows an empty advisor message rather than an error.

## Run the full demo

```bash
docker compose -f docker-compose.yml -f processing/streaming/docker-compose.streaming.yml \
               -f serving/docker-compose.runtime.yml up -d
sh storage/init_hbase.sh                                   # once (MSYS_NO_PATHCONV=1 in Git Bash)

# batch layer history (once): 1M-row seed -> Silver -> hourly stats, correlations, model
python scripts/build_replay_seed.py --target-rows 1000000 --output-dir data/replay_seed_batch
C="docker compose -f docker-compose.yml -f processing/streaming/docker-compose.streaming.yml -f serving/docker-compose.runtime.yml"
$C exec spark-master sh processing/batch/run_batch.sh rebuild_silver --seed data/replay_seed_batch/opensky_sea_seed.jsonl \
   --silver-path data/silver_batch/telemetry --silver-weather-path data/silver_batch/weather
$C exec spark-master sh processing/batch/run_batch.sh batch_analytics \
   --silver-path data/silver_batch/telemetry --silver-weather-path data/silver_batch/weather
$C exec spark-master sh processing/batch/run_batch.sh train_congestion_model \
   --silver-path data/silver_batch/telemetry --silver-weather-path data/silver_batch/weather --results-path data/batch_results
```

Open http://localhost:8501. The `producers` service replays the seed at `REPLAY_RATE` (100 ev/s) and polls Open-Meteo every
5 minutes; the `advisor` service rescoring the live minute starts after the speed layer has a few minutes of Silver.

Host-only development: `pip install -r requirements.txt -r dashboard/requirements.txt`, then
`HBASE_HOST=127.0.0.1 streamlit run dashboard/app.py` (the host cannot read the named volume, so point `GOLD_BASE_PATH` at a
copy of `data/gold`).

## Windows notes (Docker Desktop)

- **Bind mount speed.** Small-file I/O through the NTFS bind mount was about 6x slower than the Docker VM's disk
  (200 write+rename: 3,867 ms vs 661 ms). With `data/` on the bind mount, micro-batches grew from 9 to 18 s; on the named
  volume they ran at a 3.56 s median over 162 batches. That is why the runtime override exists.
- **Host producers.** Kafka advertises `localhost:9092`; on Windows `localhost` resolves to `::1` first, which Docker
  Desktop did not forward, so host-side producers failed with `NoBrokersAvailable` / send timeouts. The `producers` service
  runs them inside the network instead. Advertising `127.0.0.1` in `docker-compose.yml` would also fix it.
- **Spark containers as root.** Named volumes are root-owned and `apache/spark` runs as uid 185, so the override sets
  `user: "0"` on the services that write to them.

## Verified results (Windows 11, Docker Desktop 16 vCPU / 8 GB, 5 Dec 2026)

| Check | Result |
| :--- | :--- |
| Speed layer, replay 1x for 27 min | 162 micro-batches, 163,440 rows, batch median 3.56 s / p95 5.59 s / max 6.95 s, e2e latency avg 8.93 s |
| DLQ, 2,000 msgs with 5 % corrupt | 100 / 100 in `flight-dlq`, per-reason counts equal to the injector, job kept running |
| HBase writes | 194,890 puts over 16 regions, 3.8 to 8.3 % per region (even split 6.25 %) |
| Dashboard HBase lookup | 20 rows in 17 to 37 ms over Thrift (first call 253 ms, cold pool) |
| Dashboard render (NFR-05) | 771 reruns, median 121 ms, p95 466 ms; heaviest tab (prescriptive) p95 1,076 ms |
| Batch reproduction | RF selected again; test F1 0.961 / PR-AUC 0.941 vs persistence-peak 0.947 / 0.952 |
| Tests | `tests/test_serving.py` 9 passed; full Spark suite 82 passed in `apache/spark:3.5.3` |
