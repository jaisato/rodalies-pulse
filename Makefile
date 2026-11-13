.PHONY: help install lint typecheck test-py test-go test dbt-build eval budget infra-check prod-check ci docker-test up smoke down prod-up prod-down deploy clean

UV ?= $(shell command -v uv 2>/dev/null || echo $(HOME)/.local/bin/uv)
PYTHON := $(UV) run python
DBT := $(UV) run dbt
GO_IMAGE := golang:1.24-alpine
TF_IMAGE := hashicorp/terraform:1.10

help:
	@echo "Rodalies Pulse — Make Targets"
	@echo "  make install      Sync Python (.venv via uv) and Go module dependencies"
	@echo "  make lint         Run Ruff linter & formatter check"
	@echo "  make typecheck    Run Mypy strict static typing check"
	@echo "  make test-go      Run Go producer, GTFS-RT wire, contract & DLQ tests"
	@echo "  make test-py      Run Python lakehouse, Iceberg time-travel, Soda & API tests"
	@echo "  make dbt-build    Compile and execute dbt-duckdb Gold models + 25+ data tests"
	@echo "  make test         Run full unit + integration + dbt + Go test suite"
	@echo "  make eval         Run end-to-end SLA & lakehouse evaluation benchmark (docs/eval-report.md)"
	@echo "  make budget       Verify monthly cloud cost <= 35.00 EUR cap"
	@echo "  make infra-check  Validate Terraform HCL formatting & schema (no apply)"
	@echo "  make ci           Full local CI gate (lint + typecheck + budget + infra-check + test + eval)"
	@echo "  make up           Start full Docker Compose stack (Kafka, Schema Registry, S3, Iceberg, Flink, Go, API, Portal)"
	@echo "  make smoke        Execute end-to-end Docker Compose smoke verification"
	@echo "  make down         Stop Docker Compose stack and clean ephemeral volumes"

install:
	$(UV) sync --python 3.12 --group dev

lint:
	$(UV) run ruff check src tests scripts dashboard/serve_portal.py
	$(UV) run ruff format --check src tests scripts dashboard/serve_portal.py

typecheck:
	$(UV) run mypy src

test-go:
	@if command -v go >/dev/null 2>&1; then \
		cd ingestion-go && go test -v -race ./...; \
	else \
		docker run --rm -u "$$(id -u):$$(id -g)" -e GOCACHE=/tmp/gocache -e GOMODCACHE=/tmp/gomodcache -v "$(CURDIR)/ingestion-go:/src" -v "$(CURDIR)/contracts:/contracts:ro" -v "$(CURDIR)/schemas:/schemas:ro" -v "$(CURDIR)/data:/data:ro" -w /src $(GO_IMAGE) go test -v ./...; \
	fi

test-py:
	$(UV) run pytest

dbt-build:
	DUCKDB_PATH="$(CURDIR)/warehouse/rodalies_gold.duckdb" $(PYTHON) -m rodalies_pulse.lakehouse.processor --bootstrap-warehouse
	cd dbt && DUCKDB_PATH="$(CURDIR)/warehouse/rodalies_gold.duckdb" $(DBT) build --profiles-dir .

test: test-go test-py dbt-build

eval:
	$(PYTHON) -m rodalies_pulse.eval_runner

budget:
	$(PYTHON) scripts/check_budget.py

infra-check: budget
	docker run --rm -u "$$(id -u):$$(id -g)" -v "$(CURDIR)/infra/terraform:/tf" -w /tf $(TF_IMAGE) fmt -check
	docker run --rm -v "$(CURDIR)/infra/terraform:/tf" -w /tf $(TF_IMAGE) init -backend=false -input=false
	docker run --rm -v "$(CURDIR)/infra/terraform:/tf" -w /tf $(TF_IMAGE) validate

prod-check:
	bash scripts/deploy_prod.sh --validate

ci: lint typecheck infra-check prod-check test eval

docker-test:
	docker build -f Dockerfile.app -t rodalies-pulse-app:local .
	docker run --rm rodalies-pulse-app:local sh -c "python -m rodalies_pulse.lakehouse.processor --bootstrap-warehouse && cd /app/dbt && dbt build --profiles-dir . && python -m rodalies_pulse.eval_runner"

up:
	docker compose up -d --build

smoke:
	bash scripts/smoke_compose.sh

down:
	docker compose down -v --remove-orphans

prod-up:
	docker compose -f compose.yaml -f compose.prod.yaml --env-file .env.prod up -d --build --remove-orphans

prod-down:
	docker compose -f compose.yaml -f compose.prod.yaml down --remove-orphans

deploy:
	bash scripts/deploy_prod.sh
