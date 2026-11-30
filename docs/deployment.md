# Deployment checklist

The default Compose file is optimized for local operation. Use the production override as an
explicit deployment choice:

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml config --quiet
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
```

## Before deployment

- Copy `.env.example` to a deployment-only environment file; never commit it.
- Use a managed secret store for `POSTGRES_PASSWORD` and `API_KEY_FILE`.
- Generate an API key of at least 32 characters and rotate it through the platform secret workflow.
- Set `API_AUTH_ENABLED=true` and keep PostgreSQL/Redpanda private.
- Put TLS and user authentication/rate limiting in front of the API and dashboard.
- Set retention periods, connection-pool limits, and producer rates for the target workload.
- Confirm model artifacts are built from the intended training revision and mounted read-only.
- Test `make retention-preview` and `make backup` against the deployment database.

## Startup and smoke test

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml ps
curl http://127.0.0.1:8000/live
curl http://127.0.0.1:8000/ready
curl -H "X-API-Key: $STREAMGUARD_API_KEY" http://127.0.0.1:8000/metrics/pipeline
```

The API must be `healthy`, `/ready` must return `200`, and the dashboard should be opened only
through the configured TLS ingress. Confirm consumer logs show batches being processed and monitor
logs show completed drift checks.

## Operations

- Run a verified backup before migrations or model changes.
- Apply `make migrate` before starting application workers after a schema release.
- Schedule `make retention` only after reviewing `make retention-preview` output.
- Track API readiness, request latency, consumer batch failures, DLQ growth, and drift status.
- Keep Docker log rotation enabled and forward structured logs to centralized storage.
- Exercise restore procedures against an isolated database on a defined schedule.

## Rollback

1. Stop traffic at the ingress and record the current release and migration revision.
2. Preserve logs and create a final backup if PostgreSQL is healthy.
3. Deploy the previous application image and configuration.
4. Do not downgrade the database schema automatically; only use a tested down migration or restore
   into an isolated database first.
5. Verify `/ready`, consumer processing, dashboard access, and data freshness before reopening
   traffic.

Resource limits and `no-new-privileges` are configured in `docker-compose.prod.yml`. They are guard
rails, not a substitute for host capacity planning, network policy, TLS, or managed secrets.
