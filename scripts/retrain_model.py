"""Train and safely promote a model candidate after confirmed feature drift.

Usage: python -m scripts.retrain_model --confirm
"""

import argparse
import json
import os
import time
from pathlib import Path

import numpy as np
import numpy.typing as npt
from sqlalchemy import Engine, select

from common.config import Settings, load_settings
from common.tables import connect_from_settings, drift_metrics, model_evaluations
from ml.model import ModelArtifact, Scorer, load_artifact, save_artifact, train_model
from ml.model_registry import archive_current
from ml.train import make_dataset, make_dataset_with_kinds, metrics_from_flags


def drift_is_confirmed(engine: Engine) -> bool:
    stmt = (
        select(drift_metrics.c.feature, drift_metrics.c.drift_detected)
        .distinct(drift_metrics.c.feature)
        .order_by(drift_metrics.c.feature, drift_metrics.c.computed_at.desc())
    )
    with engine.connect() as conn:
        return any(detected for _feature, detected in conn.execute(stmt))


def evaluate_model(
    model: ModelArtifact,
    x_test: npt.NDArray[np.float64],
    y_test: npt.NDArray[np.bool_],
) -> dict[str, float]:
    _scores, flags = Scorer(model).score(x_test)
    metrics = metrics_from_flags(flags, y_test)
    return {key: float(metrics[key]) for key in ("precision", "recall", "f1")}


def record_evaluation(
    engine: Engine,
    model_version: str,
    sample_count: int,
    metrics: dict[str, float],
    baseline_version: str | None,
    promoted: bool,
) -> None:
    with engine.begin() as conn:
        conn.execute(
            model_evaluations.insert().values(
                model_version=model_version,
                sample_count=sample_count,
                precision=metrics["precision"],
                recall=metrics["recall"],
                f1=metrics["f1"],
                baseline_version=baseline_version,
                promoted=promoted,
            )
        )


def retrain_once(settings: Settings, args: argparse.Namespace, engine: Engine) -> dict[str, object]:
    if not drift_is_confirmed(engine):
        return {"status": "skipped", "reason": "no confirmed drift"}
    model_path = Path(settings.model_path)
    candidate_path = model_path.with_suffix(".candidate.joblib")
    x_train, _ = make_dataset(args.samples, args.seed, anomaly_rate=0.0)
    candidate = train_model(x_train, args.seed)
    save_artifact(candidate, candidate_path)
    x_test, y_test, _ = make_dataset_with_kinds(args.test_samples, args.seed + 1, anomaly_rate=0.05)
    candidate_metrics = evaluate_model(candidate, x_test, y_test)
    current_metrics = None
    current_version = None
    if model_path.exists():
        current = load_artifact(model_path)
        current_version = current.metadata["model_version"]
        current_metrics = evaluate_model(current, x_test, y_test)
    promoted = current_metrics is None or candidate_metrics["f1"] >= current_metrics["f1"]
    if promoted:
        archive_current(model_path)
        os.replace(candidate_path, model_path)
        model_path.with_name("model_metadata.json").write_text(
            json.dumps(candidate.metadata, indent=2), encoding="utf-8"
        )
    else:
        candidate_path.unlink(missing_ok=True)
    record_evaluation(
        engine,
        candidate.metadata["model_version"],
        args.test_samples,
        candidate_metrics,
        current_version,
        promoted,
    )
    return {
        "status": "promoted" if promoted else "rejected",
        "candidate_version": candidate.metadata["model_version"],
        "candidate_metrics": candidate_metrics,
        "current_metrics": current_metrics,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--confirm", action="store_true", help="confirm retraining and promotion")
    parser.add_argument("--samples", type=int, default=20_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--test-samples", type=int, default=10_000)
    parser.add_argument("--scheduled", action="store_true", help="repeat checks on an interval")
    parser.add_argument("--interval-seconds", type=int, default=3600)
    args = parser.parse_args()
    if not args.confirm and not args.scheduled:
        parser.error("--confirm or --scheduled is required")
    if args.interval_seconds <= 0:
        parser.error("--interval-seconds must be positive")

    settings = load_settings()
    engine = connect_from_settings(settings)
    try:
        last_result: dict[str, object] = {"status": "skipped"}
        while True:
            last_result = retrain_once(settings, args, engine)
            print(json.dumps(last_result, sort_keys=True))
            if not args.scheduled:
                break
            time.sleep(args.interval_seconds)
        return 0 if last_result.get("status") in {"promoted", "skipped"} else 1
    finally:
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
