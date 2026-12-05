# Batch Layer — Spark SQL Analytics, MLlib Risk Model, Prescriptive Advisor & Benchmarks

Owner: **Tubagus Dafa Izza Fariz** · PRD FR-09 → FR-11, §9.4, §11

```
replay seed JSONL ──► rebuild_silver (optional, no Kafka) ──┐
speed layer (Kafka → Spark) ────────────────────────────────┴─► Silver telemetry tgl/region + Silver weather tgl/hub_code
                                                                   │
                         features.py: hub × minute table (complete grid, as-of weather, trends, 30–60 min label)
                                                                   │
        ┌──────────────────────────────┬───────────────────────────┴───────────────┐
 batch_analytics                 train_congestion_model                      prescriptive_engine
 hourly_hub_stats.parquet        RF vs GBT (MLlib Pipeline)                  PRD §9.4 score + tier + actions
 weather_holding_corr.parquet    models/congestion_{rf,gbt}_v1/              data/gold/prescriptive_advice.json
 weather_holding_windows.parquet models/congestion_model.json
```

## Files

| File | What it does |
| :--- | :--- |
| `processing/batch/common.py` | Paths, `build_spark()` (UTC, Snappy), atomic JSON writer |
| `processing/batch/scoring.py` | PRD §9.4 congestion score / tiers and the `pressure_index` used for the ML label (pure Python) |
| `processing/batch/features.py` | Hub × minute feature table: traffic counts, 15-min trends, as-of weather, look-ahead label |
| `processing/batch/rebuild_silver.py` | Recomputes Silver from the replay seed with the speed-layer code + Open-Meteo 15-min weather |
| `processing/batch/batch_analytics.py` | `hourly_hub_stats`, `weather_holding_corr`, `weather_holding_windows` (Gold) |
| `processing/batch/train_congestion_model.py` | MLlib `StringIndexer + VectorAssembler + RandomForest/GBT`, chronological split, baselines |
| `processing/batch/prescriptive_engine.py` | Scores every hub and writes `prescriptive_advice.json` (PRD §8.6) |
| `processing/batch/run_batch.sh` | Container entrypoint (`spark-submit`, installs numpy/requests into `/tmp/pydeps`) |
| `benchmarks/bench_storage.py` | Benchmark 1: CSV vs Parquet vs partitioned Parquet, 3 queries × 3 runs (median) |
| `benchmarks/bench_streaming.py` | Benchmark 2: replay 1x vs 10x, micro-batch duration + Kafka consumer lag |
| `benchmarks/test_fault_tolerance.py` | Benchmark 3: `docker kill` mid-replay of 10,000 events, restart, count Silver |
| `benchmarks/bench_hbase.py` | Benchmark 4: 100 random `icao24` narrow scans, median / p95 |
| `benchmarks/stack.py` | Docker/Kafka/checkpoint helpers shared by benchmarks 2 and 3 |
| `benchmarks/plot_results.py` | PNG charts for the report from `benchmarks/results/*.json` |
| `tests/test_prescriptive.py` | Score/tier/advice contract tests + PySpark test of the feature table (grid, label, as-of weather) |

## Run

Host (Java 17 + `pip install -r requirements.txt -r processing/batch/requirements-batch.txt`):

```bash
python -m processing.batch.rebuild_silver          # only when Silver was not filled by the speed layer
python -m processing.batch.batch_analytics
python -m processing.batch.train_congestion_model
python -m processing.batch.prescriptive_engine     # --as-of 2026-12-05T20:00:00Z / --kpi-source silver
```

Docker (stack running):

```bash
docker compose exec spark-master sh processing/batch/run_batch.sh all
```

Benchmarks (results land in `benchmarks/results/`, charts via `python -m benchmarks.plot_results`):

```bash
python -m benchmarks.bench_storage                                   # Spark only, no Docker needed
docker compose -f docker-compose.yml -f processing/streaming/docker-compose.streaming.yml up -d
sh storage/init_hbase.sh
python -m benchmarks.bench_streaming                                 # ~10 min (2 × 3 min replay + drain)
python -m benchmarks.test_fault_tolerance                            # exit code 0 = exactly-once proven
python -m benchmarks.bench_hbase --backend thrift
```

`bench_streaming` and `test_fault_tolerance` call `processing/streaming/reset_stream_state.sh`, which wipes
`checkpoints/`, `data/silver` and `data/gold`. Run the batch jobs again afterwards (or rebuild Silver).

## Definitions

- **Feature grid:** one row per hub per minute, including minutes without traffic (zeros). Weather is the latest
  observation at or before the end of the minute; before a hub's first observation the first one is used.
- **Label `label_congested_60m`:** 1 when the peak `pressure_idx` in `[t+30, t+60]` minutes is ≥ 0.40, where
  `pressure_idx = (0.30·T_norm + 0.30·H_norm + 0.20·W_idx) / 0.80` (the PRD §9.4 score without the ML term). At 0.40
  the observable terms alone contribute 32 points, so the hub reaches `HOLD_ADVISORY` (≥ 40) once the risk term is
  ≥ 0.4.
- **Split:** chronological 70/30. The last 60 minutes of training are dropped (their labels look into the test
  period). RF vs GBT is chosen on a validation slice (last 20 % of training), never on the test set.
- **`hourly_hub_stats.arrival_aircraft`:** distinct aircraft below 1,000 m (or on the ground) within the 30 km inner
  terminal radius during that hour.
- **Prescriptive inputs:** `active_aircraft_80km`/`holding_count` come from the speed layer's `hub_kpi_live.parquet`
  when it exists, otherwise from the last complete Silver minute. `--as-of` always uses Silver.

## Handoff to David (serving / dashboard)

- `data/gold/prescriptive_advice.json`: exact PRD §8.6 shape, all 5 hubs in `config/hubs.json` order.
- `data/gold/hourly_hub_stats.parquet`: `hub_code, tgl, hour_utc, hour_local, minutes_observed, positions,
  approach_aircraft, arrival_aircraft, holding_aircraft, rapid_descent_aircraft, emergency_aircraft, avg_active_80km,
  peak_active_80km, peak_holding_count, avg_altitude_m, avg_velocity_ms, avg_weather_severity_idx, is_peak_hour`.
- `data/gold/weather_holding_corr.parquet`: `hub_code (CGK…SUB | ALL), weather_variable, pearson_r, n_windows,
  weather_min, weather_max, holding_mean`. `pearson_r` is NULL when one side is constant.
- `data/gold/weather_holding_windows.parquet`: 15-min points (`holding_aircraft` vs weather) for the scatter chart.
- All are Parquet directories replaced atomically; `pandas.read_parquet(path)` reads them.
- Report numbers and charts: `benchmarks/results/*.json|csv|png`.

## Verified results (macOS arm64, Docker Desktop 8 CPU / 7.7 GB, 5 Dec 2026)

Dataset: replay seed built with `python scripts/build_replay_seed.py --target-rows 1000000 --output-dir
data/replay_seed_batch` (same OpenSky snapshot and RNG seed, so its first 210,000 rows equal the default seed),
Silver rebuilt with `rebuild_silver`: 1,000,000 rows, 3,108 aircraft, 14.8 h (09:52 → 00:39 UTC), 25,036 holding
rows. Weather comes from Open-Meteo at 15-minute resolution, 305 rows. The seed extends past the time it was fetched,
so part of that weather is forecast, not observation.

| Benchmark | Result |
| :--- | :--- |
| 1. Storage (1 M rows, median of 3 runs) | CSV 151.9 MB, Parquet 37.4 MB, partitioned 36.0 MB. Partitioned vs CSV: Q1 2.55×, Q2 2.71×, Q3 (1 hub, 1 date) 5.34×. Plain Parquet: 2.62× / 1.92× / 2.32×. The ≥ 3× target is met only by the partition-pruned query. |
| 2. Streaming 1x (100 ev/s × 180 s) | 18,000 sent = 18,000 processed, 19 batches, micro-batch mean 1.79 s / p95 4.00 s, e2e latency avg 6.96 s (worst batch p95 13.9 s), peak lag 1,175, drained 10 s after the producer stopped |
| 2. Streaming 10x (1,000 ev/s × 180 s) | 180,000 sent = 180,000 processed, 19 batches, micro-batch mean 2.45 s / p95 4.82 s (< 10 s trigger), e2e latency avg 7.44 s (worst batch p95 14.6 s), peak lag 11,650 (≈ one trigger interval), drained 8 s after stop |
| 3. Fault tolerance | `docker kill` after 4,416 committed / 5,064 sent of 10,000; restart replayed batch 3 from driver snapshot 2; Silver = **10,000 rows, 0 duplicate keys**; kill → backlog drained in 32 s |
| 4. HBase (Thrift, 100 random `icao24`, limit 20) | median **5.17 ms**, p95 **10.51 ms**, p99 16.4 ms, 19.4 rows per lookup |
| MLlib (test = last 30 % of time, 1,245 rows, 22.6 % positive) | RandomForest selected (validation PR-AUC 1.00 vs GBT 0.85). Test: RF PR-AUC 0.968 / F1 0.892, GBT 0.964 / 0.896. Baselines: persistence-now 0.865 / 0.392, persistence-peak-30m 0.970 / 0.886, no-skill PR-AUC 0.226 |

On this replay data the model clearly beats no-skill and persistence-now. Against the strongest naive forecast
(persistence-peak-30m) it is level: F1 +0.005, PR-AUC −0.002. The seed's traffic is stationary (holding scenarios
are injected on a fixed schedule), so persisting the last 30 minutes is already very accurate; `hub_idx` is the
most important feature (0.29).
Weather vs holding correlations are weak (|r| ≤ 0.30 per hub, except SIN gusts r = −0.69 on 60 windows), as
expected: holding events in the seed are not weather-driven.
