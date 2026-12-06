"""Pipeline health (speed-layer metrics, DLQ, micro-batch log) and the four PRD §11 benchmarks
plus the MLlib evaluation, read from ``benchmarks/results`` (FR-12 view 4)."""

from __future__ import annotations

from typing import Any

import altair as alt
import pandas as pd
import streamlit as st

from dashboard.components.theme import (
    BLUE, SEVERITY_COLORS, age_seconds, fmt_int, fmt_num, fmt_time, kpi_card, parse_iso,
)
from serving.serving_repo import ServingRepository

FORMAT_LABELS = {"csv": "CSV", "parquet": "Parquet", "parquet_partitioned": "Parquet partitioned"}
QUERY_LABELS = {
    "Q1_density_per_hub": "Q1 density per hub",
    "Q2_join_telemetry_weather": "Q2 telemetry × weather",
    "Q3_filter_hub_date": "Q3 one hub, one date",
}


def render_health(metrics: dict[str, Any], batch_log: pd.DataFrame, render_ms: list[float]) -> None:
    tel = metrics.get("telemetry", {})
    dlq = metrics.get("dlq", {})
    wx = metrics.get("weather", {})
    updated = parse_iso(metrics.get("updated_at"))
    age = age_seconds(updated)
    valid = tel.get("total_valid_rows", 0) or 0
    dlq_total = dlq.get("total", 0) or 0
    ratio = 100.0 * dlq_total / (valid + dlq_total) if (valid + dlq_total) else 0.0
    p95_render = sorted(render_ms)[int(0.95 * (len(render_ms) - 1))] if render_ms else None

    cards = [
        kpi_card("Valid rows processed", fmt_int(valid), f"{fmt_int(tel.get('batches'))} micro-batches"),
        kpi_card("Dead-letter queue", fmt_int(dlq_total), f"{ratio:.2f}% of all events"),
        kpi_card("Last micro-batch", fmt_num(tel.get("duration_s"), 2, " s"),
                 f"trigger 10 s · {fmt_int(tel.get('rows'))} rows"),
        kpi_card("End-to-end latency", fmt_num((tel.get("e2e_latency_ms_avg") or 0) / 1000, 1, " s"),
                 f"p95 {fmt_num((tel.get('e2e_latency_ms_p95') or 0) / 1000, 1, ' s')} · NFR-01 ≤ 15 s"),
        kpi_card("HBase backend", str(tel.get("hbase_backend", "–")), f"{fmt_int(tel.get('hbase_rows'))} puts last batch"),
        kpi_card("Dashboard render p95", fmt_num(p95_render, 0, " ms") if p95_render else "–",
                 f"{len(render_ms)} reruns this session · NFR-05 ≤ 2,000 ms"),
    ]
    st.markdown('<div class="af-kpis">' + "".join(cards) + '</div>', unsafe_allow_html=True)
    st.caption(
        f"pipeline_metrics.json updated {fmt_time(updated, with_date=True)}"
        + (f" ({age:.0f} s ago)" if age is not None else "")
        + f" · weather rows {fmt_int(wx.get('total_rows'))} for {', '.join(wx.get('hubs_with_weather', []))}"
    )

    left, right = st.columns([1.6, 1])
    with left:
        st.markdown("##### Micro-batch duration and end-to-end latency")
        if batch_log.empty:
            st.info("stream_batch_log.jsonl is empty.")
        else:
            df = batch_log[["batch_id", "duration_s", "e2e_latency_ms_avg", "e2e_latency_ms_p95", "rows"]].copy()
            df["latency avg (s)"] = df["e2e_latency_ms_avg"] / 1000.0
            df["latency p95 (s)"] = df["e2e_latency_ms_p95"] / 1000.0
            df = df.rename(columns={"duration_s": "batch duration (s)"})
            long = df.melt("batch_id", ["batch duration (s)", "latency avg (s)", "latency p95 (s)"],
                           var_name="series", value_name="seconds")
            lines = alt.Chart(long).mark_line(point=True).encode(
                x=alt.X("batch_id:Q", title="micro-batch id"),
                y=alt.Y("seconds:Q", title="seconds"),
                color=alt.Color("series:N", title=None, legend=alt.Legend(orient="bottom"),
                                scale=alt.Scale(
                                    domain=["batch duration (s)", "latency avg (s)", "latency p95 (s)"],
                                    range=[BLUE, SEVERITY_COLORS["MEDIUM"], SEVERITY_COLORS["HIGH"]],
                                )),
                tooltip=["batch_id", "series", alt.Tooltip("seconds:Q", format=".2f")],
            )
            rule = alt.Chart(pd.DataFrame({"y": [15]})).mark_rule(color=SEVERITY_COLORS["CRITICAL"], strokeDash=[4, 4]).encode(y="y:Q")
            st.altair_chart((lines + rule).properties(height=260), width="stretch")
    with right:
        st.markdown("##### DLQ by error reason")
        reasons = dlq.get("by_reason", {})
        if not reasons:
            st.info("No message has been routed to flight-dlq yet.")
        else:
            df = pd.DataFrame({"reason": list(reasons), "messages": list(reasons.values())})
            st.altair_chart(
                alt.Chart(df).mark_bar(color=SEVERITY_COLORS["HIGH"]).encode(
                    y=alt.Y("reason:N", title=None, sort="-x", axis=alt.Axis(labelLimit=260)),
                    x=alt.X("messages:Q", title="messages"),
                    tooltip=["reason", "messages"],
                ).properties(height=260),
                width="stretch",
            )


def _storage(repo: ServingRepository) -> None:
    data = repo.benchmark("storage_benchmark")
    if not data:
        st.info("storage_benchmark.json missing")
        return
    df = pd.DataFrame(data["results"])
    df["query"] = df["query"].map(QUERY_LABELS).fillna(df["query"])
    df["format"] = df["format"].map(FORMAT_LABELS).fillna(df["format"])
    table = df.pivot(index="query", columns="format", values="median_s")
    speed = df[df["format"] == "Parquet partitioned"].set_index("query")["speedup_vs_csv"]
    table["speed-up (partitioned vs CSV)"] = speed.map(lambda v: f"{v:.2f}×")
    sizes = data.get("size_mb", {})
    st.markdown(
        f"{fmt_int(data.get('telemetry_rows'))} rows · median of {data.get('runs_per_query')} runs after "
        f"{data.get('warmup_runs')} warm-up · size CSV {sizes.get('csv', {}).get('telemetry')} MB, "
        f"Parquet {sizes.get('parquet', {}).get('telemetry')} MB, partitioned "
        f"{sizes.get('parquet_partitioned', {}).get('telemetry')} MB"
    )
    left, right = st.columns([1, 1])
    left.dataframe(table, column_config={c: st.column_config.NumberColumn(c, format="%.4f s")
                                         for c in ("CSV", "Parquet", "Parquet partitioned")})
    chart = repo.benchmark_chart("storage_benchmark")
    if chart:
        right.image(str(chart))


def _streaming(repo: ServingRepository) -> None:
    data = repo.benchmark("streaming_benchmark")
    if not data:
        st.info("streaming_benchmark.json missing")
        return
    cols = ["label", "events_sent", "rows_processed", "achieved_rate_eps", "batches", "batch_duration_mean_s",
            "batch_duration_p95_s", "e2e_latency_avg_ms", "e2e_latency_p95_max_ms", "peak_consumer_lag", "drain_time_s"]
    df = pd.DataFrame(data["runs"])[cols].set_index("label")
    left, right = st.columns([1, 1])
    left.dataframe(df.T, column_config={"1x": st.column_config.NumberColumn("1x (100 ev/s)"),
                                        "10x": st.column_config.NumberColumn("10x (1,000 ev/s)")})
    chart = repo.benchmark_chart("streaming_benchmark")
    if chart:
        right.image(str(chart))


def _fault(repo: ServingRepository) -> None:
    data = repo.benchmark("fault_tolerance")
    if not data:
        st.info("fault_tolerance.json missing")
        return
    silver = data.get("silver", {})
    cols = st.columns(4)
    cols[0].markdown(kpi_card("Events sent", fmt_int(data.get("events_sent"))), unsafe_allow_html=True)
    cols[1].markdown(kpi_card("Silver rows after restart", fmt_int(silver.get("rows"))), unsafe_allow_html=True)
    cols[2].markdown(kpi_card("Duplicate keys", fmt_int(silver.get("duplicates")),
                              accent=BLUE if silver.get("duplicates") == 0 else SEVERITY_COLORS["CRITICAL"]), unsafe_allow_html=True)
    cols[3].markdown(kpi_card("Kill → drained", fmt_num(data.get("recovery_s"), 0, " s")), unsafe_allow_html=True)
    timeline = pd.DataFrame(data.get("timeline", []))
    if not timeline.empty:
        st.dataframe(timeline, hide_index=True)
    for line in data.get("restore_log", []):
        st.code(line, language=None)


def _hbase(repo: ServingRepository) -> None:
    data = repo.benchmark("hbase_benchmark")
    if not data:
        st.info("hbase_benchmark.json missing")
        return
    cols = st.columns(4)
    cols[0].markdown(kpi_card("Median", fmt_num(data.get("median_ms"), 2, " ms")), unsafe_allow_html=True)
    cols[1].markdown(kpi_card("p95", fmt_num(data.get("p95_ms"), 2, " ms"), "FR-08 target < 50 ms"),
                     unsafe_allow_html=True)
    cols[2].markdown(kpi_card("p99", fmt_num(data.get("p99_ms"), 2, " ms")), unsafe_allow_html=True)
    cols[3].markdown(kpi_card("Rows per lookup", fmt_num(data.get("avg_rows_returned"), 1),
                              f"limit {data.get('scan_limit')} · {data.get('lookups')} lookups"), unsafe_allow_html=True)
    chart = repo.benchmark_chart("hbase_benchmark")
    if chart:
        st.image(str(chart), width=720)


def _model(repo: ServingRepository) -> None:
    data = repo.benchmark("ml_model_metrics")
    if not data:
        st.info("ml_model_metrics.json missing")
        return
    rows = []
    for name, m in data.get("test", {}).items():
        rows.append({"model": f"{name} (MLlib)", "PR-AUC": m["pr_auc"], "F1": m["f1"], "precision": m["precision"],
                     "recall": m["recall"]})
    for name, m in data.get("baselines_test", {}).items():
        rows.append({"model": f"baseline: {name}", "PR-AUC": m.get("pr_auc"), "F1": m.get("f1", m.get("f1_always_positive")),
                     "precision": m.get("precision"), "recall": m.get("recall")})
    split = data.get("data", {})
    st.markdown(
        f"Selected **{data.get('selected_model')}** by {data.get('selection_rule')}. Test set "
        f"{fmt_int(split.get('test_rows'))} hub-minutes, {fmt_int(split.get('test_positive'))} positive."
    )
    left, right = st.columns([1.1, 1])
    left.dataframe(pd.DataFrame(rows), hide_index=True,
                   column_config={c: st.column_config.NumberColumn(c, format="%.3f")
                                  for c in ("PR-AUC", "F1", "precision", "recall")})
    imp = pd.DataFrame({"feature": list(data.get("feature_importances", {})),
                        "importance": list(data.get("feature_importances", {}).values())}).head(10)
    right.altair_chart(
        alt.Chart(imp).mark_bar(color=BLUE).encode(
            y=alt.Y("feature:N", sort="-x", title=None), x=alt.X("importance:Q", title="RF feature importance"),
            tooltip=["feature", "importance"],
        ).properties(height=260),
        width="stretch",
    )


def render_benchmarks(repo: ServingRepository) -> None:
    st.caption("Results committed in benchmarks/results by the benchmark scripts (PRD §11).")
    sections = st.tabs(["1 · Storage format", "2 · Streaming 1x vs 10x", "3 · Fault tolerance",
                        "4 · HBase lookup", "MLlib model"])
    with sections[0]:
        _storage(repo)
    with sections[1]:
        _streaming(repo)
    with sections[2]:
        _fault(repo)
    with sections[3]:
        _hbase(repo)
    with sections[4]:
        _model(repo)
