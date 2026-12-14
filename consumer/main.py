"""Composition root for the Kafka consumer process."""

import logging
import os
import signal
from pathlib import Path
from types import FrameType

from prometheus_client import start_http_server

from common.config import load_settings
from common.logging_setup import setup_logging
from common.tables import connect_from_settings
from consumer.observability import consumer_registry, update_service_metrics
from consumer.service import ConsumerService
from ml.model import Scorer, load_artifact

log = logging.getLogger("consumer")


def main() -> None:
    setup_logging()
    cfg = load_settings()
    scorer = Scorer(load_artifact(Path(cfg.model_path)))
    log.info("model loaded", extra={"model_version": scorer.version})
    engine = connect_from_settings(cfg)
    service = ConsumerService(cfg, engine, scorer)
    start_http_server(int(os.getenv("METRICS_PORT", "9101")), registry=consumer_registry)

    def stop(signum: int, frame: FrameType | None) -> None:
        service.stop()

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    try:
        service.run()
    finally:
        update_service_metrics(service)
        engine.dispose()


if __name__ == "__main__":
    main()
