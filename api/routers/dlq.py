"""Dead-letter review and controlled replay routes."""

import json
from collections.abc import Mapping

from confluent_kafka import Producer
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import ValidationError
from sqlalchemy import Engine

from api.dependencies import get_engine
from api.schemas import DlqEventOut, DlqReplayOut, DlqReplayRequest, DlqValidationOut
from common import dlq
from common.config import load_settings
from common.schema import SensorReading

router = APIRouter(prefix="/dlq", tags=["dead letters"])


def _message_key(payload: bytes) -> str | None:
    try:
        value = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    sensor_id = value.get("sensor_id") if isinstance(value, Mapping) else None
    return sensor_id if isinstance(sensor_id, str) and sensor_id else None


@router.get("", response_model=list[DlqEventOut])
def pending_events(
    limit: int = Query(50, ge=1, le=1000),
    db: Engine = Depends(get_engine),
) -> list[DlqEventOut]:
    """Return pending DLQ events for operator review."""
    events = dlq.load_replay_events(db, limit=limit)
    return [
        DlqEventOut(
            id=event.id,
            received_at=event.received_at,
            error=event.error,
            replay_attempts=event.replay_attempts,
            replay_last_error=event.replay_last_error,
            payload_preview=event.raw_payload[:240].decode(errors="replace"),
            raw_payload=event.raw_payload.decode(errors="replace"),
        )
        for event in events
    ]


@router.post("/{event_id}/validate", response_model=DlqValidationOut)
def validate_event(
    event_id: int,
    body: DlqReplayRequest,
    db: Engine = Depends(get_engine),
) -> DlqValidationOut:
    """Validate a proposed replacement without publishing or changing replay state."""
    events = dlq.load_replay_events(db, limit=1, event_ids=[event_id])
    if not events:
        raise HTTPException(status_code=404, detail="pending DLQ event not found")
    if body.payload is None:
        return DlqValidationOut(valid=False, errors=["payload is required"])
    try:
        SensorReading.model_validate(body.payload)
    except ValidationError as exc:
        return DlqValidationOut(valid=False, errors=[str(error) for error in exc.errors()])
    return DlqValidationOut(valid=True, errors=[])


@router.post("/{event_id}/replay", response_model=DlqReplayOut)
def replay_event(
    event_id: int,
    body: DlqReplayRequest | None = None,
    db: Engine = Depends(get_engine),
) -> DlqReplayOut:
    """Replay one payload and mark it only after Kafka confirms delivery."""
    events = dlq.load_replay_events(db, limit=1, event_ids=[event_id])
    if not events:
        raise HTTPException(status_code=404, detail="pending DLQ event not found")
    event = events[0]
    payload = event.raw_payload
    if body is not None and body.payload is not None:
        payload = json.dumps(body.payload, separators=(",", ":")).encode()
    settings = load_settings()
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})
    result: dict[str, str | None] = {}
    try:
        producer.produce(
            settings.kafka_topic,
            payload,
            key=_message_key(payload),
            headers=[("dlq_event_id", str(event.id).encode())],
            on_delivery=lambda error, _message: result.__setitem__(
                "error", None if error is None else str(error)
            ),
        )
        producer.poll(0)
        producer.flush(10)
    except Exception as exc:
        result["error"] = str(exc)
    error = result.get("error", "Kafka delivery confirmation timed out")
    if error is not None:
        dlq.record_replay_results(db, [], {event.id: error})
        raise HTTPException(status_code=503, detail=f"replay delivery failed: {error}")
    dlq.record_replay_results(db, [event.id], {})
    return DlqReplayOut(id=event.id, status="delivered")
