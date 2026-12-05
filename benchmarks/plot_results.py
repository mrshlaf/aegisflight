"""Charts for the final report from ``benchmarks/results/*.json`` (needs matplotlib; run on the host).

    python -m benchmarks.plot_results     # → benchmarks/results/*.png (only for results that exist)
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, Optional

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

RESULTS = Path(__file__).resolve().parent / "results"
FORMAT_LABELS = {"csv": "CSV", "parquet": "Parquet", "parquet_partitioned": "Parquet partisi (tgl/region)"}


def _load(name: str) -> Optional[Dict[str, Any]]:
    path = RESULTS / name
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None


def storage_chart(report: Dict[str, Any]) -> None:
    queries = list(dict.fromkeys(r["query"] for r in report["results"]))
    formats = list(FORMAT_LABELS)
    fig, (ax_t, ax_s) = plt.subplots(1, 2, figsize=(13, 4.8), gridspec_kw={"width_ratios": [3, 1.2]})
    width = 0.27
    for i, fmt in enumerate(formats):
        medians = [next(r["median_s"] for r in report["results"] if r["query"] == q and r["format"] == fmt)
                   for q in queries]
        bars = ax_t.bar([x + (i - 1) * width for x in range(len(queries))], medians, width, label=FORMAT_LABELS[fmt])
        if fmt != "csv":
            for bar, q in zip(bars, queries):
                speedup = next(r["speedup_vs_csv"] for r in report["results"] if r["query"] == q and r["format"] == fmt)
                ax_t.annotate(f"{speedup:.1f}×", (bar.get_x() + bar.get_width() / 2, bar.get_height()),
                              ha="center", va="bottom", fontsize=8)
    ax_t.set_xticks(range(len(queries)))
    ax_t.set_xticklabels([q.replace("_", " ", 1) for q in queries], fontsize=8)
    ax_t.set_ylabel("Median (detik, 3 run)")
    ax_t.set_title(f"Kueri Spark SQL — {report.get('telemetry_rows', 0):,} baris telemetri")
    ax_t.legend(fontsize=8)
    sizes = [report["size_mb"][f]["telemetry"] for f in formats]
    ax_s.bar([FORMAT_LABELS[f].split(" ")[0] + ("\npartisi" if "partitioned" in f else "") for f in formats], sizes,
             color=["C0", "C1", "C2"])
    ax_s.set_ylabel("Ukuran di disk (MB)")
    ax_s.set_title("Ukuran penyimpanan")
    fig.tight_layout()
    fig.savefig(RESULTS / "storage_benchmark.png", dpi=150)
    plt.close(fig)


def streaming_chart(report: Dict[str, Any]) -> None:
    fig, (ax_lag, ax_dur) = plt.subplots(1, 2, figsize=(12, 4.5))
    for run in report["runs"]:
        samples = run["lag_samples"]
        ax_lag.plot([s["t_s"] for s in samples], [s["lag"] for s in samples],
                    label=f"{run['label']} ({run['target_rate_eps']:.0f} ev/dtk)")
    ax_lag.set_xlabel("Waktu sejak replay dimulai (detik)")
    ax_lag.set_ylabel("Consumer lag (event)")
    ax_lag.set_title("Consumer lag Kafka → Spark")
    ax_lag.legend()
    labels = [r["label"] for r in report["runs"]]
    ax_dur.bar([x - 0.2 for x in range(len(labels))], [r["batch_duration_mean_s"] or 0 for r in report["runs"]], 0.4,
               label="rata-rata")
    ax_dur.bar([x + 0.2 for x in range(len(labels))], [r["batch_duration_p95_s"] or 0 for r in report["runs"]], 0.4,
               label="p95")
    ax_dur.axhline(report.get("trigger_s", 10), color="red", linestyle="--", label="trigger 10 dtk")
    ax_dur.set_xticks(range(len(labels)))
    ax_dur.set_xticklabels(labels)
    ax_dur.set_ylabel("Durasi micro-batch (detik)")
    ax_dur.set_title("Durasi micro-batch")
    ax_dur.legend()
    fig.tight_layout()
    fig.savefig(RESULTS / "streaming_benchmark.png", dpi=150)
    plt.close(fig)


def hbase_chart(report: Dict[str, Any], name: str) -> None:
    latencies = [s["latency_ms"] for s in report["samples"]]
    fig, ax = plt.subplots(figsize=(7, 4.2))
    ax.hist(latencies, bins=25, color="C2")
    for value, label, style in ((report["median_ms"], "median", "-"), (report["p95_ms"], "p95", "--")):
        ax.axvline(value, color="black", linestyle=style, label=f"{label} {value:.1f} ms")
    ax.set_xlabel("Latensi lookup (ms)")
    ax.set_ylabel("Jumlah lookup")
    ax.set_title(f"HBase ({report['backend']}): {report['lookups']} lookup acak icao24, limit {report['scan_limit']}")
    ax.legend()
    fig.tight_layout()
    fig.savefig(RESULTS / f"{name}.png", dpi=150)
    plt.close(fig)


def ml_chart(report: Dict[str, Any]) -> None:
    selected = report["selected_algorithm"]
    rows = [(f"Model {a}", m) for a, m in report["test"].items()]
    baselines = report["baselines_test"]
    rows += [("Persistence (now)", baselines["persistence_current_pressure"]),
             ("Persistence (peak 30m)", baselines["persistence_recent_peak_pressure"])]
    fig, (ax_m, ax_cm) = plt.subplots(1, 2, figsize=(12, 4.5), gridspec_kw={"width_ratios": [2, 1]})
    for i, metric in enumerate(("pr_auc", "f1")):
        ax_m.bar([x + (i - 0.5) * 0.38 for x in range(len(rows))], [m[metric] for _, m in rows], 0.38,
                 label=metric.upper().replace("_", "-"))
    ax_m.axhline(baselines["no_skill"]["pr_auc"], color="grey", linestyle=":", label="PR-AUC no-skill")
    ax_m.set_xticks(range(len(rows)))
    ax_m.set_xticklabels([n for n, _ in rows], fontsize=8)
    ax_m.set_ylim(0, 1.05)
    ax_m.set_title("Set uji (kronologis): model vs baseline")
    ax_m.legend(fontsize=8)
    cm = report["test"][selected]["confusion_matrix"]
    grid = [[cm["tn"], cm["fp"]], [cm["fn"], cm["tp"]]]
    ax_cm.imshow(grid, cmap="Blues")
    for r in range(2):
        for c in range(2):
            ax_cm.text(c, r, str(grid[r][c]), ha="center", va="center", fontsize=12)
    ax_cm.set_xticks([0, 1])
    ax_cm.set_xticklabels(["prediksi 0", "prediksi 1"])
    ax_cm.set_yticks([0, 1])
    ax_cm.set_yticklabels(["aktual 0", "aktual 1"])
    ax_cm.set_title(f"Confusion matrix ({report['selected_model']})")
    fig.tight_layout()
    fig.savefig(RESULTS / "ml_model_metrics.png", dpi=150)
    plt.close(fig)


def main() -> int:
    made = []
    for name, chart in (("storage_benchmark.json", storage_chart), ("streaming_benchmark.json", streaming_chart),
                        ("ml_model_metrics.json", ml_chart)):
        report = _load(name)
        if report is not None:
            chart(report)
            made.append(name.replace(".json", ".png"))
    for name in ("hbase_benchmark", "hbase_benchmark_sqlite"):
        report = _load(f"{name}.json")
        if report is not None:
            hbase_chart(report, name)
            made.append(f"{name}.png")
    print("charts:", ", ".join(made) or "none (no results yet)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
