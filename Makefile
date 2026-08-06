.PHONY: infra-up infra-down core agent demo-order web test build smoke

infra-up:
	docker compose up -d postgres redis redpanda

infra-down:
	docker compose down

core:
	cd services/core && go run ./cmd/server

agent:
	cd services/agent && ../../.venv/bin/uvicorn app.main:app --reload --port 8000

demo-order:
	cd services/demo-order && go run .

web:
	cd apps/web && npm run dev

test:
	cd services/core && go test ./...
	cd services/demo-order && go test ./...
	cd services/agent && ../../.venv/bin/pytest -q
	cd apps/web && npm test

build:
	cd services/core && go build ./cmd/server
	cd services/demo-order && go build .
	cd apps/web && npm run build

smoke:
	./scripts/acceptance.sh
