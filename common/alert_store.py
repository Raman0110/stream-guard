"""Persistence helpers for operational alert lifecycle state."""

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import Engine, func, select, update
from sqlalchemy.dialects.postgresql import insert

from common.tables import alert_events


@dataclass(frozen=True)
class AlertRecord:
    id: int
    fingerprint: str
    code: str
    severity: str
    message: str
    sensor_id: str | None
    first_seen: datetime
    last_seen: datetime
    acknowledged_at: datetime | None
    acknowledged_by: str | None
    resolved_at: datetime | None
    resolved_by: str | None


def fingerprint(code: str, sensor_id: str | None) -> str:
    return f"{code}:{sensor_id or '-'}"


def sync_alerts(engine: Engine, alerts: list[dict[str, str | None]]) -> list[AlertRecord]:
    """Upsert active alerts and resolve previously open alerts that disappeared."""
    active_fingerprints = [
        fingerprint(item["code"] or "", item.get("sensor_id")) for item in alerts
    ]
    with engine.begin() as conn:
        for item in alerts:
            item_fingerprint = fingerprint(item["code"] or "", item.get("sensor_id"))
            stmt = insert(alert_events).values(
                fingerprint=item_fingerprint,
                code=item["code"],
                severity=item["severity"],
                message=item["message"],
                sensor_id=item.get("sensor_id"),
            )
            conn.execute(
                stmt.on_conflict_do_update(
                    index_elements=[alert_events.c.fingerprint],
                    set_={
                        "severity": stmt.excluded.severity,
                        "message": stmt.excluded.message,
                        "last_seen": func.now(),
                        "resolved_at": None,
                    },
                )
            )
        resolve_stmt = update(alert_events).where(alert_events.c.resolved_at.is_(None))
        if active_fingerprints:
            resolve_stmt = resolve_stmt.where(
                alert_events.c.fingerprint.not_in(active_fingerprints)
            )
        conn.execute(resolve_stmt.values(resolved_at=func.now()))
        if not active_fingerprints:
            return []
        rows = conn.execute(
            select(alert_events).where(alert_events.c.fingerprint.in_(active_fingerprints))
        )
        return [AlertRecord(**row._mapping) for row in rows]


def load_alert_history(engine: Engine, limit: int = 100) -> list[AlertRecord]:
    stmt = select(alert_events).order_by(alert_events.c.last_seen.desc()).limit(limit)
    with engine.connect() as conn:
        return [AlertRecord(**row._mapping) for row in conn.execute(stmt)]


def acknowledge_alert(engine: Engine, alert_id: int, actor: str) -> bool:
    with engine.begin() as conn:
        result = conn.execute(
            update(alert_events)
            .where(alert_events.c.id == alert_id, alert_events.c.acknowledged_at.is_(None))
            .values(acknowledged_at=func.now(), acknowledged_by=actor)
        )
    return result.rowcount > 0


def resolve_alert(engine: Engine, alert_id: int, actor: str) -> bool:
    with engine.begin() as conn:
        result = conn.execute(
            update(alert_events)
            .where(alert_events.c.id == alert_id, alert_events.c.resolved_at.is_(None))
            .values(resolved_at=func.now(), resolved_by=actor)
        )
    return result.rowcount > 0
