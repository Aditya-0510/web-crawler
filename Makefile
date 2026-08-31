# Distributed Web Crawler & Search Engine
#
# Run `make help` for the list of targets.

SHELL       := /bin/sh
GO          ?= go
COMPOSE     ?= docker compose
SERVICES    := api scheduler crawler-worker indexer search
WORKERS     ?= 3
PKG         := ./...

.DEFAULT_GOAL := help

## help: list available targets
.PHONY: help
help:
	@grep -E '^## ' $(MAKEFILE_LIST) | sed 's/^## //' | awk -F': ' '{printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2}'

## build: compile every service binary into ./bin
.PHONY: build
build:
	@mkdir -p bin
	@for svc in $(SERVICES); do \
		echo "building $$svc"; \
		CGO_ENABLED=0 $(GO) build -trimpath -o bin/$$svc ./cmd/$$svc || exit 1; \
	done

## fmt: format all Go source
.PHONY: fmt
fmt:
	$(GO) fmt $(PKG)

## vet: run go vet
.PHONY: vet
vet:
	$(GO) vet $(PKG)

## lint: run golangci-lint if installed, otherwise vet
.PHONY: lint
lint:
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run --timeout 5m; \
	else \
		echo "golangci-lint not installed, falling back to go vet"; \
		$(GO) vet $(PKG); \
	fi

## tidy: sync go.mod/go.sum
.PHONY: tidy
tidy:
	$(GO) mod tidy

## test: run unit tests with the race detector (alias for test-unit)
.PHONY: test
test: test-unit

## test-unit: fast tests, no infrastructure required
.PHONY: test-unit
test-unit:
	$(GO) test -race -count=1 $(PKG)

## test-integration: component tests against the running docker stack
.PHONY: test-integration
test-integration:
	$(GO) test -race -count=1 -tags=integration -timeout 10m ./tests/integration/...

## test-e2e: full pipeline test against the running docker stack
.PHONY: test-e2e
test-e2e:
	$(GO) test -count=1 -tags=e2e -timeout 15m -v ./tests/e2e/...

## test-all: unit, integration and end-to-end tests
.PHONY: test-all
test-all: test-unit test-integration test-e2e

## ui-install: install frontend dependencies
.PHONY: ui-install
ui-install:
	cd web && npm install

## ui-dev: run the Vite dev server against a locally running API
.PHONY: ui-dev
ui-dev:
	cd web && npm run dev

## ui-build: type-check and build the production frontend bundle
.PHONY: ui-build
ui-build:
	cd web && npm run build

## ui-typecheck: type-check the frontend without emitting
.PHONY: ui-typecheck
ui-typecheck:
	cd web && npm run typecheck

## cover: unit test coverage report
.PHONY: cover
cover:
	$(GO) test -race -count=1 -coverprofile=coverage.out $(PKG)
	$(GO) tool cover -func=coverage.out | tail -n 1

## run: start the full stack in the foreground
.PHONY: run
run: docker-up

## docker-build: build all service images
.PHONY: docker-build
docker-build:
	$(COMPOSE) build

## docker-up: start the whole stack (WORKERS=n to scale crawlers)
.PHONY: docker-up
docker-up:
	$(COMPOSE) up --build -d --scale crawler-worker=$(WORKERS)
	@echo "UI       http://localhost:3001"
	@echo "API      http://localhost:8080"
	@echo "Search   http://localhost:8082/api/v1/search?q=distributed+systems"
	@echo "Grafana  http://localhost:3000"

## docker-down: stop the stack and remove volumes
.PHONY: docker-down
docker-down:
	$(COMPOSE) down -v --remove-orphans

## docker-stop: stop the stack but keep data
.PHONY: docker-stop
docker-stop:
	$(COMPOSE) stop

## scale: change the number of crawler workers (make scale WORKERS=5)
.PHONY: scale
scale:
	$(COMPOSE) up -d --no-recreate --scale crawler-worker=$(WORKERS)

## logs: follow logs of all services
.PHONY: logs
logs:
	$(COMPOSE) logs -f --tail=100

## logs-workers: follow crawler worker logs only
.PHONY: logs-workers
logs-workers:
	$(COMPOSE) logs -f --tail=100 crawler-worker

## ps: show the state of every container
.PHONY: ps
ps:
	$(COMPOSE) ps

## health: check the API health endpoint
.PHONY: health
health:
	@curl -fsS http://localhost:8080/api/v1/health | (command -v jq >/dev/null 2>&1 && jq . || cat)

## demo: crawl the bundled test site and search it
.PHONY: demo
demo:
	@echo "submitting crawl of the bundled test site..."
	@curl -fsS -X POST http://localhost:8080/api/v1/crawls \
		-H 'Content-Type: application/json' \
		-d '{"seed_urls":["http://test-site/"],"max_depth":2,"max_pages":25}'
	@echo ""
	@echo "waiting for crawl and indexing..."
	@sleep 25
	@curl -fsS 'http://localhost:8080/api/v1/search?q=distributed+systems'
	@echo ""

## clean: remove build artefacts
.PHONY: clean
clean:
	rm -rf bin coverage.out web/dist
