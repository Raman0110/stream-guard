"""Dead-letter review and replay persistence helpers shared by services."""

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import Engine, func, select, update

from common.tables import dlq_events


@dataclass(frozen=True)
class ReplayEvent:
    id: int
    raw_payload: bytes
    error: str
    received_at: datetime
    replay_attempts: int
    replay_last_error: str | None = None


def load_replay_events(
    engine: Engine,
    *,
    limit: int = 100,
    event_ids: list[int] | None = None,
) -> list[ReplayEvent]:
    """Load unreplayed DLQ events in receive order for review or replay."""
    stmt = (
        select(
            dlq_events.c.id,
            dlq_events.c.raw_payload,
            dlq_events.c.error,
            dlq_events.c.received_at,
            dlq_events.c.replay_attempts,
            dlq_events.c.replay_last_error,
        )
        .where(dlq_events.c.replayed_at.is_(None))
        .order_by(dlq_events.c.received_at, dlq_events.c.id)
        .limit(limit)
    )
    if event_ids:
        stmt = stmt.where(dlq_events.c.id.in_(event_ids))
    with engine.connect() as conn:
        return [
            ReplayEvent(
                id=event_id,
                raw_payload=raw_payload.encode("utf-8"),
                error=error,
                received_at=received_at,
                replay_attempts=replay_attempts,
                replay_last_error=replay_last_error,
            )
            for (
                event_id,
                raw_payload,
                error,
                received_at,
                replay_attempts,
                replay_last_error,
            ) in conn.execute(stmt)
        ]


def record_replay_results(
    engine: Engine,
    delivered: list[int],
    failed: dict[int, str],
) -> None:
    """Persist replay outcomes while retaining the original DLQ payload and error."""
    if not delivered and not failed:
        return
    with engine.begin() as conn:
        if delivered:
            conn.execute(
                update(dlq_events)
                .where(dlq_events.c.id.in_(delivered))
                .values(
                    replayed_at=func.now(),
                    replay_attempts=dlq_events.c.replay_attempts + 1,
                    replay_last_error=None,
                )
            )
        for event_id, error in failed.items():
            conn.execute(
                update(dlq_events)
                .where(dlq_events.c.id == event_id)
                .values(
                    replay_attempts=dlq_events.c.replay_attempts + 1,
                    replay_last_error=error[:2000],
                )
            )
