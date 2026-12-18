"""Persistence helpers for operational alert lifecycle state."""

from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime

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
    last_notified_at: datetime | None = None
    model_version: str | None = None
    feedback_label: str | None = None
    feedback_by: str | None = None
    feedback_at: datetime | None = None
    notification_due: bool = False


def fingerprint(code: str, sensor_id: str | None) -> str:
    return f"{code}:{sensor_id or '-'}"


def sync_alerts(
    engine: Engine,
    alerts: list[dict[str, str | None]],
    *,
    cooldown_seconds: float = 300.0,
    escalation_rules: Mapping[str, Mapping[str, str | float]] | None = None,
) -> list[AlertRecord]:
    """Deduplicate active alerts, apply escalation, and resolve disappeared conditions."""
    if cooldown_seconds < 0:
        raise ValueError("alert cooldown must not be negative")
    rules = escalation_rules or {}
    active_fingerprints = [
        fingerprint(item["code"] or "", item.get("sensor_id")) for item in alerts
    ]
    now = datetime.now(UTC)
    with engine.begin() as conn:
        existing_rows = conn.execute(
            select(alert_events).where(alert_events.c.fingerprint.in_(active_fingerprints))
        )
        existing = {row.fingerprint: AlertRecord(**row._mapping) for row in existing_rows}
        due: set[str] = set()
        reactivated: set[str] = set()
        for item in alerts:
            item_fingerprint = fingerprint(item["code"] or "", item.get("sensor_id"))
            previous = existing.get(item_fingerprint)
            rule = rules.get(item["code"] or "")
            if previous is not None and previous.resolved_at is None and rule:
                after_seconds = float(rule.get("after_seconds", 0))
                target_severity = str(rule.get("severity", item["severity"]))
                first_seen = previous.first_seen
                if first_seen.tzinfo is None:
                    first_seen = first_seen.replace(tzinfo=UTC)
                severity_rank = {"warning": 1, "critical": 2}
                if (now - first_seen).total_seconds() >= after_seconds and severity_rank.get(
                    target_severity, 0
                ) > severity_rank.get(str(item["severity"]), 0):
                    item["severity"] = target_severity
            if previous is None or previous.resolved_at is not None:
                due.add(item_fingerprint)
                if previous is not None:
                    reactivated.add(item_fingerprint)
            elif previous.last_notified_at is None:
                due.add(item_fingerprint)
            else:
                notified_at = previous.last_notified_at
                if notified_at.tzinfo is None:
                    notified_at = notified_at.replace(tzinfo=UTC)
                if (now - notified_at).total_seconds() >= cooldown_seconds:
                    due.add(item_fingerprint)
            stmt = insert(alert_events).values(
                fingerprint=item_fingerprint,
                code=item["code"],
                severity=item["severity"],
                message=item["message"],
                sensor_id=item.get("sensor_id"),
                last_notified_at=now if item_fingerprint in due else None,
                model_version=item.get("model_version"),
            )
            conn.execute(
                stmt.on_conflict_do_update(
                    index_elements=[alert_events.c.fingerprint],
                    set_={
                        "severity": stmt.excluded.severity,
                        "message": stmt.excluded.message,
                        "last_seen": func.now(),
                        "resolved_at": None,
                        "model_version": stmt.excluded.model_version,
                    },
                )
            )
        if reactivated:
            conn.execute(
                update(alert_events)
                .where(alert_events.c.fingerprint.in_(reactivated))
                .values(
                    first_seen=now,
                    acknowledged_at=None,
                    acknowledged_by=None,
                )
            )
        if due:
            conn.execute(
                update(alert_events)
                .where(alert_events.c.fingerprint.in_(due))
                .values(last_notified_at=now)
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
        return [
            replace(AlertRecord(**row._mapping), notification_due=record_fingerprint in due)
            for row in rows
            for record_fingerprint in [row.fingerprint]
        ]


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


def record_feedback(engine: Engine, alert_id: int, label: str, actor: str) -> bool:
    """Store an operator label for a model-generated alert."""
    with engine.begin() as conn:
        result = conn.execute(
            update(alert_events)
            .where(alert_events.c.id == alert_id)
            .values(feedback_label=label, feedback_by=actor, feedback_at=func.now())
        )
    return result.rowcount > 0
