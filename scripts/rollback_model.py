"""Restore an archived model artifact.

Usage: python -m scripts.rollback_model [--version VERSION]
"""

import argparse
import json
from pathlib import Path

from common.config import load_settings
from ml.model_registry import available_versions, rollback


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", help="archived version; defaults to the previous active model")
    parser.add_argument("--confirm", action="store_true", help="confirm the rollback")
    args = parser.parse_args()
    settings = load_settings()
    model_path = Path(settings.model_path)
    if not args.confirm:
        print(
            json.dumps(
                {
                    "status": "confirmation_required",
                    "versions": available_versions(model_path),
                }
            )
        )
        return 2
    artifact = rollback(model_path, args.version)
    print(
        json.dumps(
            {
                "status": "rolled_back",
                "model_version": artifact.metadata["model_version"],
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
