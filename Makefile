.PHONY: infra-up infra-down core execution-worker agent demo-order web test build smoke agent-baseline

infra-up:
	docker compose up -d postgres redis redpanda

infra-down:
	docker compose down

core:
	cd services/core && go run ./cmd/server

execution-worker:
	cd services/core && go run ./cmd/execution-worker

agent:
	cd services/agent && ../../.venv/bin/uvicorn app.main:app --reload --port 8000

agent-baseline:
	cd services/agent && ../../.venv/bin/python -m evals.baseline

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
	cd services/executor && go build .
	cd services/demo-order && go build .
	cd apps/web && npm run build

smoke:
	./scripts/acceptance.sh
