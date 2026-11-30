"""Review and explicitly replay rejected sensor messages from the PostgreSQL DLQ audit table."""

import argparse
import json
from pathlib import Path

from confluent_kafka import Producer
from sqlalchemy import Engine

from common import dlq as db
from common.config import load_settings
from common.tables import connect_from_settings


def message_key(payload: bytes) -> str | None:
    """Recover the original sensor key when the rejected payload is JSON."""
    try:
        value = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    sensor_id = value.get("sensor_id") if isinstance(value, dict) else None
    return sensor_id if isinstance(sensor_id, str) and sensor_id else None


def load_replacement(path: Path) -> bytes:
    payload = path.read_bytes()
    json.loads(payload)
    return payload


def replay(
    engine: Engine,
    producer: Producer,
    topic: str,
    events: list[db.ReplayEvent],
    replacements: dict[int, bytes],
) -> tuple[list[int], dict[int, str]]:
    delivered: list[int] = []
    failed: dict[int, str] = {}
    callbacks: dict[int, str | None] = {}
    for event in events:
        payload = replacements.get(event.id, event.raw_payload)
        try:
            producer.produce(
                topic,
                payload,
                key=message_key(payload),
                headers=[("dlq_event_id", str(event.id).encode())],
                on_delivery=lambda error, _message, event_id=event.id: callbacks.__setitem__(
                    event_id, None if error is None else str(error)
                ),
            )
            producer.poll(0)
        except Exception as exc:
            callbacks[event.id] = str(exc)
    producer.flush(10)
    for event in events:
        error = callbacks.get(event.id, "Kafka delivery confirmation timed out")
        if error is None:
            delivered.append(event.id)
        else:
            failed[event.id] = error
    db.record_replay_results(engine, delivered, failed)
    return delivered, failed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=20)
    parser.add_argument("--id", dest="event_ids", type=int, action="append")
    parser.add_argument("--replacement", action="append", metavar="ID=FILE")
    parser.add_argument("--apply", action="store_true", help="publish events and record outcomes")
    args = parser.parse_args()
    if args.limit < 1 or args.limit > 1000:
        parser.error("--limit must be between 1 and 1000")
    if args.replacement and not args.apply:
        parser.error("--replacement requires --apply")

    replacements: dict[int, bytes] = {}
    for item in args.replacement or []:
        event_id, separator, filename = item.partition("=")
        if not separator or not event_id.isdigit() or not filename:
            parser.error("--replacement must use ID=FILE")
        replacements[int(event_id)] = load_replacement(Path(filename))

    settings = load_settings()
    engine = connect_from_settings(settings)
    try:
        events = db.load_replay_events(engine, limit=args.limit, event_ids=args.event_ids)
        if not args.apply:
            for event in events:
                print(
                    json.dumps(
                        {
                            "id": event.id,
                            "received_at": event.received_at.isoformat(),
                            "error": event.error,
                            "replay_attempts": event.replay_attempts,
                            "payload_preview": event.raw_payload[:160].decode(errors="replace"),
                        },
                        sort_keys=True,
                    )
                )
            return 0
        producer = Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})
        delivered, failed = replay(engine, producer, settings.kafka_topic, events, replacements)
        print(json.dumps({"delivered": delivered, "failed": failed}, sort_keys=True))
        return 0 if not failed else 1
    finally:
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
