# Dead-letter recovery

Invalid messages are retained in PostgreSQL and published to `sensor-readings-dlq`. The original
payload and validation error remain immutable audit data. Replay state is stored separately on the
DLQ row, so an operator can retry a message without losing the reason it was rejected.

The dashboard's **Dead-letter recovery** panel provides the same review and unchanged-payload
replay workflow. It uses the authenticated API, so the action is available only when the
dashboard has a valid `API_KEY` and API authentication is enabled.

The payload editor in that panel can also submit a corrected JSON object. The original rejected
payload remains unchanged in the audit row; only the corrected payload is sent to the sensor topic.
Use **Validate** first to check the replacement against the sensor reading contract without
publishing it or changing replay state.

## Review pending events

The command is safe by default and only prints a bounded preview:

```bash
docker compose run --rm retention python -m scripts.replay_dlq --limit 20
```

Filter to one event with `--id 42`, or provide multiple `--id` options. The preview includes the
event ID, original validation error, replay attempts, and a short payload preview.

## Replay unchanged payloads

After confirming that a temporary validation or downstream issue is fixed:

```bash
docker compose run --rm retention python -m scripts.replay_dlq --id 42 --apply
```

The message is sent to the main `sensor-readings` topic with its sensor key when one can be read
from JSON. A `dlq_event_id` header lets downstream tooling correlate the replay. Successful replay
sets `replayed_at`; failures increment `replay_attempts` and retain the error for another attempt.

## Replay a corrected payload

For a malformed event that has been repaired, keep the original row and supply a replacement file:

```bash
docker compose run --rm retention python -m scripts.replay_dlq \
  --id 42 --replacement 42=./repaired-reading.json --apply
```

Replacement files must contain valid JSON. They are published as the replay payload; the original
raw payload remains unchanged in `dlq_events`.

## Safety rules

- Preview before applying; there is no implicit write mode.
- Replays are at-least-once. A crash after Kafka delivery but before the database update can cause
  a duplicate, so the consumer's `(sensor_id, timestamp)` idempotency key remains essential.
- Do not replay a payload repeatedly while its validation error is unresolved; it will return to the
  DLQ and create noise.
- Keep replacement files outside Git and remove them after the recovery operation.
