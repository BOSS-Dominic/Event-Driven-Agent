# EDAP developer entry points (Tier 2: one-command targets).
#
# Windows note: `make` is optional; the same commands are in README.md and
# scripts/*.ps1. On Windows set PYTHON to the repo venv, e.g.
#   make test PYTHON=.venv/Scripts/python.exe
PYTHON ?= python
GO ?= go
COMPOSE ?= docker compose -f deploy/compose.yml
KUBECTL ?= kubectl

.PHONY: help test test-go test-python lint build up down logs eval negatives capacity docs docs-check dashboards architecture demo
.PHONY: kind-acceptance tier3-images tier3-deploy

help:
	@echo "EDAP targets:"
	@echo "  test            go test + python unit tests"
	@echo "  test-go         go vet + go test + go build"
	@echo "  test-python     pytest (live integrations are opt-in via env)"
	@echo "  lint            go vet + ruff check python"
	@echo "  build           go build all binaries into bin/"
	@echo "  up / down       Docker Compose stack (Kafka, Redis, gateway, aggregator, ...)"
	@echo "  eval            live 192-task evaluation (requires kind + Compose + vLLM + services)"
	@echo "  negatives       negative-sample checks"
	@echo "  capacity        capacity_plan scenario"
	@echo "  demo            automated 90-second terminal demo (live pending fault + agent)"
	@echo "  docs            regenerate architecture.svg + Grafana ConfigMaps"
	@echo "  docs-check      verify headline doc numbers + evidence snapshots"
	@echo "  tier3-images    build/import Go+Python images into kind (Tier 3)"
	@echo "  tier3-deploy    Helm deploy edap + monitoring scrape update (Tier 3)"

test: test-go test-python

test-go:
	$(GO) vet ./...
	$(GO) test ./...
	$(GO) build ./...

test-python:
	$(PYTHON) -m pytest python/tests -q

lint:
	$(GO) vet ./...
	$(PYTHON) -m ruff check python

build:
	mkdir -p bin
	$(GO) build -trimpath -o bin/gateway.exe ./cmd/gateway
	$(GO) build -trimpath -o bin/aggregator.exe ./cmd/aggregator
	$(GO) build -trimpath -o bin/lag-exporter.exe ./cmd/lag-exporter
	$(GO) build -trimpath -o bin/tool-service.exe ./cmd/tool-service
	$(GO) build -trimpath -o bin/executor.exe ./cmd/executor
	$(GO) build -trimpath -o bin/fault-http.exe ./cmd/fault-http

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f --tail=100

# The evaluation targets need the real local stack, kind + monitoring, the host
# tool-service/MCP/fault-http and vLLM; see docs/eval-results.md and docs/vllm-ttft.md.
eval:
	$(PYTHON) -m eval.live_eval --rounds 3 --concurrency 6
	$(PYTHON) -m eval.score

negatives:
	$(PYTHON) -m eval.negatives

capacity:
	$(PYTHON) -m eval.capacity_plan

demo:
	powershell -NoProfile -ExecutionPolicy Bypass -File scripts/demo_90s.ps1

docs: docs-check dashboards architecture

docs-check:
	$(PYTHON) scripts/check_doc_numbers.py

dashboards:
	$(PYTHON) deploy/grafana/build_dashboards.py --check

architecture:
	$(PYTHON) scripts/render_architecture.py

tier3-images:
	pwsh -File scripts/tier3-build-images.ps1

tier3-deploy:
	pwsh -File scripts/tier3-deploy.ps1 -UpgradeMonitoring
