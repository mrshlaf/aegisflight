"""Spark MLlib congestion-risk model: P(hub congested 30–60 minutes ahead) = ``ml_risk_prob_60m``.

Data:     hub × minute feature table (``processing.batch.features``), label ``label_congested_60m``.
Split:    chronological — first 70 % of the labelled period trains, last 30 % tests. Training rows
          whose 60-minute look-ahead reaches into the test period are purged (no label leakage).
          Model choice (RandomForest vs GBT) uses a validation slice = last 20 % of the training
          period (also purged); the test set is only used for the final report.
Imbalance: balanced class weights (``weightCol``).
Baselines: *persistence-now* (score = current ``pressure_idx``), *persistence-peak* (score = peak
           ``pressure_idx`` of the last 30 min: "the next 30-minute window repeats the last one",
           the strongest naive forecast for a peak label) and *no-skill* (PR-AUC = positive rate,
           F1 of always predicting "congested").

Outputs:
  models/congestion_rf_v1/   models/congestion_gbt_v1/   (Spark PipelineModel directories)
  models/congestion_model.json                          (selected model, features, metrics)
  benchmarks/results/ml_model_metrics.json              (same metrics, for the final report)

    python -m processing.batch.train_congestion_model
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import logging
from typing import Any

from processing.batch.common import (
    HUBS_PATH,
    MODELS_PATH,
    RESULTS_PATH,
    SILVER_TELEMETRY_PATH,
    SILVER_WEATHER_PATH,
    build_spark,
    resolve,
    write_json_atomic,
)

log = logging.getLogger("aegisflight.batch.train")

TRAIN_FRACTION = 0.70
VALIDATION_FRACTION = 0.20  # of the training period
PURGE_SEC = 60 * 60  # = HORIZON_END_MIN
DECISION_THRESHOLD = 0.5
SEED = 42
MODEL_NAMES = {"random_forest": "congestion_rf_v1", "gbt": "congestion_gbt_v1"}
MODEL_INDEX_FILE = "congestion_model.json"


def build_pipeline(algorithm: str):
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
    from pyspark.ml.feature import StringIndexer, VectorAssembler

    from processing.batch.features import FEATURE_COLUMNS, LABEL_COLUMN

    indexer = StringIndexer(inputCol="hub_code", outputCol="hub_idx", handleInvalid="keep",
                            stringOrderType="alphabetAsc")
    assembler = VectorAssembler(inputCols=[*FEATURE_COLUMNS, "hub_idx"], outputCol="features")
    common = dict(featuresCol="features", labelCol=LABEL_COLUMN, weightCol="class_weight", seed=SEED)
    if algorithm == "random_forest":
        clf = RandomForestClassifier(numTrees=150, maxDepth=8, minInstancesPerNode=5, **common)
    elif algorithm == "gbt":
        clf = GBTClassifier(maxIter=80, maxDepth=4, stepSize=0.1, **common)
    else:
        raise ValueError(f"unknown algorithm {algorithm!r}")
    return Pipeline(stages=[indexer, assembler, clf])


def with_class_weights(df):
    """Balanced weights: each class contributes half of the total weight."""
    from pyspark.sql import functions as F

    from processing.batch.features import LABEL_COLUMN

    counts = {r[LABEL_COLUMN]: r["count"] for r in df.groupBy(LABEL_COLUMN).count().collect()}
    total = float(sum(counts.values()))
    weights = {label: total / (2.0 * n) for label, n in counts.items()}
    expr = F.lit(1.0)
    for label, w in weights.items():
        expr = F.when(F.col(LABEL_COLUMN) == label, F.lit(w)).otherwise(expr)
    return df.withColumn("class_weight", expr)


def binary_metrics(scored, score_col: str, pred_col: str) -> dict[str, Any]:
    """PR-AUC / ROC-AUC on ``score_col`` and F1 / confusion matrix on ``pred_col`` (0/1)."""
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.sql import functions as F

    from processing.batch.features import LABEL_COLUMN

    def auc(metric: str) -> float:
        return float(BinaryClassificationEvaluator(rawPredictionCol=score_col, labelCol=LABEL_COLUMN,
                                                   metricName=metric).evaluate(scored))

    c = scored.agg(
        F.sum(((F.col(pred_col) == 1) & (F.col(LABEL_COLUMN) == 1)).cast("int")).alias("tp"),
        F.sum(((F.col(pred_col) == 1) & (F.col(LABEL_COLUMN) == 0)).cast("int")).alias("fp"),
        F.sum(((F.col(pred_col) == 0) & (F.col(LABEL_COLUMN) == 1)).cast("int")).alias("fn"),
        F.sum(((F.col(pred_col) == 0) & (F.col(LABEL_COLUMN) == 0)).cast("int")).alias("tn"),
    ).first().asDict()
    tp, fp, fn, tn = (int(c[k] or 0) for k in ("tp", "fp", "fn", "tn"))
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {
        "pr_auc": round(auc("areaUnderPR"), 4),
        "roc_auc": round(auc("areaUnderROC"), 4),
        "f1": round(f1, 4),
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "confusion_matrix": {"tp": tp, "fp": fp, "fn": fn, "tn": tn},
    }


def model_metrics(model, df) -> dict[str, Any]:
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType

    # A plain UDF instead of pyspark.ml.functions.vector_to_array, which imports pandas
    # (absent from the apache/spark image).
    p1 = F.udf(lambda v: float(v[1]), DoubleType())
    scored = model.transform(df).withColumn("p1", p1("probability")).withColumn(
        "pred", (F.col("p1") >= DECISION_THRESHOLD).cast("int"))
    return binary_metrics(scored, "p1", "pred")


def baseline_metrics(df) -> dict[str, Any]:
    from pyspark.sql import functions as F

    from processing.batch.features import LABEL_COLUMN, LABEL_PRESSURE_THRESHOLD

    def persistence(score_col: str) -> dict[str, Any]:
        return binary_metrics(
            df.withColumn("pred", (F.col(score_col) >= LABEL_PRESSURE_THRESHOLD).cast("int")), score_col, "pred")

    positive_rate = float(df.agg(F.avg(LABEL_COLUMN)).first()[0] or 0.0)
    return {
        "persistence_current_pressure": persistence("pressure_idx"),
        "persistence_recent_peak_pressure": persistence("recent_peak_pressure_30m"),
        "no_skill": {
            "pr_auc": round(positive_rate, 4),
            "f1_always_positive": round(2 * positive_rate / (1 + positive_rate), 4) if positive_rate else 0.0,
        },
    }


def feature_importances(model) -> dict[str, float]:
    from processing.batch.features import FEATURE_COLUMNS

    names = [*FEATURE_COLUMNS, "hub_idx"]
    values = model.stages[-1].featureImportances.toArray()
    return {n: round(float(v), 4) for n, v in sorted(zip(names, values), key=lambda kv: -kv[1])}


def time_splits(labelled) -> dict[str, Any]:
    from pyspark.sql import functions as F

    lo, hi = labelled.agg(F.min("ts"), F.max("ts")).first()
    cut = lo + int((hi - lo) * TRAIN_FRACTION)
    val_cut = lo + int((cut - PURGE_SEC - lo) * (1 - VALIDATION_FRACTION))
    return {"lo": lo, "hi": hi, "test_start": cut, "train_end": cut - PURGE_SEC,
            "val_start": val_cut, "fit_end": val_cut - PURGE_SEC}


def _iso(epoch_s: int) -> str:
    return datetime.fromtimestamp(epoch_s, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Train the MLlib congestion-risk model (RF vs GBT)")
    parser.add_argument("--silver-path", default=SILVER_TELEMETRY_PATH)
    parser.add_argument("--silver-weather-path", default=SILVER_WEATHER_PATH)
    parser.add_argument("--hubs-path", default=HUBS_PATH)
    parser.add_argument("--models-path", default=MODELS_PATH)
    parser.add_argument("--results-path", default=RESULTS_PATH)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")

    from pyspark.sql import functions as F

    from processing.batch import features as fx
    from processing.streaming.geofence import load_hubs

    spark = build_spark("AegisFlight-TrainCongestionModel")
    try:
        hub_codes = [h.hub_code for h in load_hubs(resolve(args.hubs_path))]
        table = fx.load_feature_table(spark, resolve(args.silver_path), resolve(args.silver_weather_path), hub_codes)
        labelled = table.where(F.col(fx.LABEL_COLUMN).isNotNull()).cache()
        s = time_splits(labelled)
        train = with_class_weights(labelled.where(F.col("ts") <= s["train_end"])).cache()
        test = labelled.where(F.col("ts") >= s["test_start"]).cache()
        fit = with_class_weights(labelled.where(F.col("ts") <= s["fit_end"]))
        val = labelled.where((F.col("ts") >= s["val_start"]) & (F.col("ts") <= s["train_end"]))

        validation, test_results, models = {}, {}, {}
        for algorithm in MODEL_NAMES:
            validation[algorithm] = model_metrics(build_pipeline(algorithm).fit(fit), val)
            models[algorithm] = build_pipeline(algorithm).fit(train)
            test_results[algorithm] = model_metrics(models[algorithm], test)
            log.info("%s: validation=%s test=%s", algorithm, validation[algorithm], test_results[algorithm])
        selected = max(MODEL_NAMES, key=lambda a: validation[a]["pr_auc"])

        models_root = resolve(args.models_path).rstrip("/")
        for algorithm, model in models.items():
            model.write().overwrite().save(f"{models_root}/{MODEL_NAMES[algorithm]}")

        def count(df, label=None):
            return df.count() if label is None else df.where(F.col(fx.LABEL_COLUMN) == label).count()

        report = {
            "trained_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "selected_model": MODEL_NAMES[selected],
            "selected_algorithm": selected,
            "selection_rule": "highest PR-AUC on the validation slice (last 20% of the training period)",
            "model_paths": {a: f"{args.models_path.rstrip('/')}/{n}" for a, n in MODEL_NAMES.items()},
            "feature_columns": [*fx.FEATURE_COLUMNS, "hub_idx"],
            "label": {
                "column": fx.LABEL_COLUMN,
                "definition": (f"max pressure_idx over [t+{fx.HORIZON_START_MIN}, t+{fx.HORIZON_END_MIN}] min "
                               f">= {fx.LABEL_PRESSURE_THRESHOLD}"),
                "pressure_idx": "(0.30*T_norm + 0.30*H_norm + 0.20*W_idx) / 0.80  (PRD 9.4 without the ML term)",
            },
            "decision_threshold": DECISION_THRESHOLD,
            "data": {
                "labelled_period": [_iso(s["lo"]), _iso(s["hi"])],
                "train_period": [_iso(s["lo"]), _iso(s["train_end"])],
                "test_period": [_iso(s["test_start"]), _iso(s["hi"])],
                "purge_minutes": PURGE_SEC // 60,
                "train_rows": count(train), "train_positive": count(train, 1.0),
                "test_rows": count(test), "test_positive": count(test, 1.0),
            },
            "validation": validation,
            "test": test_results,
            "baselines_test": baseline_metrics(test),
            "feature_importances": feature_importances(models[selected]),
        }
        write_json_atomic(f"{models_root}/{MODEL_INDEX_FILE}", report)
        write_json_atomic(f"{resolve(args.results_path).rstrip('/')}/ml_model_metrics.json", report)
        log.info("Selected %s; test %s vs persistence %s", report["selected_model"], test_results[selected],
                 report["baselines_test"]["persistence_recent_peak_pressure"])
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
