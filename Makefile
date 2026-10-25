SHELL := /bin/sh
.DEFAULT_GOAL := help
.NOTPARALLEL:

E2E_PROJECT ?= kivodb-rs-e2e
COMPOSE = docker compose -p "$(E2E_PROJECT)" -f test/e2e/compose.yaml

.PHONY: help e2e e2e-s3 e2e-rust e2e-up e2e-down e2e-clean e2e-logs

help: ## Show available commands.
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  %-16s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

e2e: e2e-rust ## Run Rust S3 and Catalog acceptance against an isolated fixture.

e2e-s3: ## Verify an isolated S3 fixture, then remove its containers and volumes.
	sh scripts/e2e-s3.sh

e2e-rust: ## Run real Rust adapter and Catalog fault tests, then remove the fixture.
	sh scripts/e2e-s3.sh rust

e2e-up: ## Start persistent local S3 and verify readiness and conditional writes.
	$(COMPOSE) up -d seaweedfs
	$(COMPOSE) run --build --rm --no-deps s3-check

e2e-down: ## Stop the local fixture; retain its data volume.
	$(COMPOSE) down --remove-orphans

e2e-clean: ## Remove the local fixture, including its test data volume.
	$(COMPOSE) down --volumes --remove-orphans

e2e-logs: ## Show local S3 fixture logs.
	$(COMPOSE) logs --no-color seaweedfs
