.PHONY: infra-up infra-down core execution-worker event-consumer alert-consumer agent demo-order web test build smoke agent-baseline agent-shadow-eval storm-fixtures storm-baseline storm-baseline-live test-storm

infra-up:
	docker compose up -d postgres redis redpanda

infra-down:
	docker compose down

core:
	cd services/core && go run ./cmd/server

execution-worker:
	cd services/core && go run ./cmd/execution-worker

event-consumer:
	cd services/core && go run ./cmd/event-consumer

alert-consumer:
	cd services/core && go run ./cmd/alert-consumer

agent:
	cd services/agent && ../../.venv/bin/uvicorn app.main:app --reload --port 8000

agent-baseline:
	cd services/agent && ../../.venv/bin/python -m evals.baseline

agent-shadow-eval:
	cd services/agent && ../../.venv/bin/python -m evals.shadow --split validation --output evals/reports/shadow-phase4-validation.json
	cd services/agent && ../../.venv/bin/python -m evals.shadow --split holdout --output evals/reports/shadow-phase4-holdout.json

storm-fixtures:
	python3 -m benchmarks.storm.generator

storm-baseline:
	python3 -m benchmarks.storm.baseline --mode offline

storm-baseline-live:
	python3 -m benchmarks.storm.baseline --mode live

test-storm:
	python3 -m unittest benchmarks.storm.test_storm

demo-order:
	cd services/demo-order && go run .

web:
	cd apps/web && npm run dev

test:
	cd services/core && go test ./...
	cd services/executor && go test ./...
	cd services/demo-order && go test ./...
	cd services/agent && ../../.venv/bin/pytest -q
	cd apps/web && npm test

build:
	cd services/core && go build ./cmd/server
	cd services/core && go build ./cmd/execution-worker
	cd services/core && go build ./cmd/alert-consumer
	cd services/executor && go build .
	cd services/demo-order && go build .
	cd apps/web && npm run build

smoke:
	./scripts/acceptance.sh
