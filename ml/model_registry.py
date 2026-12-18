"""Filesystem registry for promoted model artifacts and rollback."""

import json
import shutil
from pathlib import Path

from ml.model import ModelArtifact, load_artifact, save_artifact


def archive_current(model_path: Path) -> Path | None:
    """Archive the active artifact before replacing it."""
    if not model_path.exists():
        return None
    artifact = load_artifact(model_path)
    archive_dir = model_path.parent / "archive"
    archive_dir.mkdir(parents=True, exist_ok=True)
    destination = archive_dir / f"model-{artifact.metadata['model_version']}.joblib"
    if not destination.exists():
        shutil.copy2(model_path, destination)
    return destination


def available_versions(model_path: Path) -> list[str]:
    """Return archived model versions, newest artifact first."""
    archive_dir = model_path.parent / "archive"
    return sorted(
        (path.stem.removeprefix("model-") for path in archive_dir.glob("model-*.joblib")),
        reverse=True,
    )


def rollback(model_path: Path, version: str | None = None) -> ModelArtifact:
    """Promote an archived version, defaulting to the newest archived model."""
    archive_dir = model_path.parent / "archive"
    versions = available_versions(model_path)
    if version is None:
        current_version = (
            load_artifact(model_path).metadata["model_version"] if model_path.exists() else ""
        )
        versions = [candidate for candidate in versions if candidate != current_version]
        version = versions[0] if versions else None
    if not version:
        raise FileNotFoundError("no archived model version is available for rollback")
    source = archive_dir / f"model-{version}.joblib"
    if not source.exists():
        raise FileNotFoundError(f"archived model version not found: {version}")
    archive_current(model_path)
    artifact = load_artifact(source)
    save_artifact(artifact, model_path)
    metadata_path = model_path.with_name("model_metadata.json")
    metadata_path.write_text(json.dumps(artifact.metadata, indent=2), encoding="utf-8")
    return artifact
