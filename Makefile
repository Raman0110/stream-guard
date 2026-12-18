.PHONY: secret up prod-up prod-config down migrate retention-preview retention retrain rollback-model dlq-preview backup train test lint scenario demo demo-reset load-test observability

secret:
	python -m scripts.generate_api_key

up:
	docker compose up -d --build

prod-config:
	docker compose -f docker-compose.yml -f docker-compose.prod.yml config --quiet

prod-up:
	docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build

scenario:
	docker compose -f docker-compose.yml -f docker-compose.scenario.yml up -d --build
	@echo "Dashboard: http://localhost:8501"
	@echo "API docs:  http://localhost:8000/docs"

down:
	docker compose down

migrate:
	docker compose run --rm migrate

retention-preview:
	docker compose run --rm retention python -m scripts.retention

retention:
	docker compose run --rm retention

retrain:
	python -m scripts.retrain_model --confirm

rollback-model:
	python -m scripts.rollback_model --confirm

dlq-preview:
	docker compose run --rm retention python -m scripts.replay_dlq --limit 20

backup:
	python -m scripts.database backup

train:
	python -m ml.train

# Guided demo: normal traffic -> anomalies -> gradual drift (drift alert shows on the dashboard).
demo:
	python -m scripts.demo

# Back to normal producer settings after the demo.
demo-reset:
	docker compose up -d --force-recreate producer

# Needs the stack running (`make up`). Two runs: steady load for latency, unthrottled for peak throughput.
load-test:
	python -m scripts.load_test --events 3000 --rate 100 --report reports/load_test_steady.md
	python -m scripts.load_test --events 10000 --rate 0 --report reports/load_test_peak.md

observability:
	docker compose --profile observability up -d prometheus grafana
	@echo "Prometheus: http://localhost:9090"
	@echo "Grafana:    http://localhost:3000"

test:
	python -m pytest --cov=common --cov=producer --cov=consumer --cov=ml --cov=api --cov=monitoring --cov=scripts --cov-report=term-missing

lint:
	ruff check .
	ruff format --check .
	mypy
