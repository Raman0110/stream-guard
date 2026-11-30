from datetime import UTC, datetime
from unittest.mock import Mock, patch

from consumer.db import ReplayEvent
from scripts.replay_dlq import message_key, replay


class DeliveringProducer:
    def __init__(self, error: object | None = None) -> None:
        self.error = error
        self.messages: list[dict[str, object]] = []

    def produce(self, topic: str, payload: bytes, **kwargs: object) -> None:
        self.messages.append({"topic": topic, "payload": payload, **kwargs})
        callback = kwargs["on_delivery"]
        assert callable(callback)
        callback(self.error, object())

    def poll(self, timeout: float) -> None:
        return None

    def flush(self, timeout: float) -> int:
        return 0


def event(event_id: int = 42) -> ReplayEvent:
    return ReplayEvent(
        id=event_id,
        raw_payload=b'{"sensor_id":"sensor-1","temperature":25}',
        error="missing humidity",
        received_at=datetime.now(UTC),
        replay_attempts=0,
    )


def test_message_key_only_accepts_nonempty_json_sensor_id() -> None:
    assert message_key(b'{"sensor_id":"sensor-1"}') == "sensor-1"
    assert message_key(b'{"sensor_id":""}') is None
    assert message_key(b"not json") is None


def test_replay_publishes_replacement_and_records_success() -> None:
    producer = DeliveringProducer()
    engine = Mock()
    replacement = b'{"sensor_id":"sensor-1","temperature":25,"humidity":50,"vibration":0.5}'

    with patch("scripts.replay_dlq.db.record_replay_results") as record:
        delivered, failed = replay(
            engine, producer, "sensor-readings", [event()], {42: replacement}
        )

    assert delivered == [42]
    assert failed == {}
    assert producer.messages[0]["payload"] == replacement
    assert producer.messages[0]["key"] == "sensor-1"
    assert producer.messages[0]["headers"] == [("dlq_event_id", b"42")]
    record.assert_called_once_with(engine, [42], {})


def test_replay_records_delivery_failure() -> None:
    producer = DeliveringProducer(error="broker unavailable")
    engine = Mock()

    with patch("scripts.replay_dlq.db.record_replay_results") as record:
        delivered, failed = replay(engine, producer, "sensor-readings", [event()], {})

    assert delivered == []
    assert failed == {42: "broker unavailable"}
    record.assert_called_once_with(engine, [], {42: "broker unavailable"})
