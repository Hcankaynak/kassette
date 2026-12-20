# Kassette build targets. `make help` lists them.
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)
BIN := bin/kassette

.PHONY: help build web go test test-go test-integration test-web lint run dev docker up up-backup down logs \
	kafka-up kafka-down up-latest down-latest helm-lint manifests release

help:
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | sed 's/:.*## /|/' | awk -F'|' '{printf "  %-18s %s\n", $$1, $$2}'

build: web go ## web + Go binary (bin/kassette)

web:
	cd web && npm ci --no-audit --no-fund && npm run build

go:
	CGO_ENABLED=0 go build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN) ./cmd/kassette

test: test-go test-web ## unit tests (Go + web)

test-go:
	go vet ./...
	go test ./...

# Real Kafka in Docker via Testcontainers (or KASSETTE_TEST_KAFKA=host:port).
test-integration: ## tests against a real Kafka (Docker)
	go test -tags integration -count=1 ./...

test-web:
	cd web && npm run typecheck && npm test

lint: ## gofmt, go vet, staticcheck (if a recent one is installed), TypeScript
	@test -z "$$(gofmt -l cmd internal)" || { echo "gofmt needed:"; gofmt -l cmd internal; exit 1; }
	go vet ./...
	go vet -tags integration ./...
	@if command -v staticcheck >/dev/null && staticcheck ./... ; then :; \
	 else echo "staticcheck skipped (not installed, or built with an older Go than go.mod needs)"; fi
	cd web && npm run typecheck

# Run the server with a throwaway dev secret key and ./data.
run: go ## run bin/kassette on :8080 with ./data
	KASSETTE_SECRET_KEY=$${KASSETTE_SECRET_KEY:-ZGV2LW9ubHktc2VjcmV0LWtleS0zMi1ieXRlcyEhISE=} $(BIN) serve --data ./data

# Frontend dev server with hot reload (proxies /api to :8080; run `make run` too).
dev: ## Vite dev server with hot reload
	cd web && npm run dev

COMPOSE := docker compose -f deploy/compose/docker-compose.yml

docker: ## build the container image
	docker build --build-arg VERSION=$(VERSION) -t kassette:$(VERSION) .

# Full local stack: Kafka + Kassette on http://localhost:8080
up: ## local stack: Kafka + Kassette + sample data
	$(COMPOSE) up -d --build --wait

# Local stack plus S3 (RustFS) and Litestream: continuous backup + restore.
up-backup: ## local stack with S3 + Litestream backups
	$(COMPOSE) --profile backup up -d --build --wait

# Published image (ghcr.io/hcankaynak/kassette:latest) + Kafka; needs KASSETTE_SECRET_KEY.
up-latest: ## Kafka + the latest published image (no local build)
	docker compose -f deploy/compose/docker-compose.latest.yml up -d --wait

down-latest: ## stop the published-image stack (volumes are kept)
	docker compose -f deploy/compose/docker-compose.latest.yml down

down: ## stop the local stack (volumes are kept)
	$(COMPOSE) --profile backup down

logs: ## follow Kassette logs
	$(COMPOSE) logs -f kassette

# Kafka only (for `make run` against localhost:9092)
kafka-up: ## start only Kafka (localhost:9092)
	$(COMPOSE) up -d --wait kafka

kafka-down: down

# ---- Kubernetes -------------------------------------------------------------
CHART := deploy/helm/kassette
LINT_KEY := ZGV2LW9ubHktc2VjcmV0LWtleS0zMi1ieXRlcyEhISE=

helm-lint: ## helm lint + render the chart's main variants (needs helm)
	helm lint $(CHART) --strict --set auth.secretKey=$(LINT_KEY)
	helm lint $(CHART) --strict --set auth.secretKey=$(LINT_KEY) --set litestream.enabled=true \
		--set litestream.replica.accessKeyId=a --set litestream.replica.secretAccessKey=b \
		--set ingress.enabled=true --set metrics.serviceMonitor.enabled=true
	helm template t $(CHART) --set auth.secretKey=$(LINT_KEY) --set litestream.enabled=true --kube-version 1.28.0 >/dev/null
	helm template t $(CHART) --set auth.secretKey=$(LINT_KEY) --set litestream.enabled=true --kube-version 1.31.0 >/dev/null
	@if helm template t $(CHART) --set auth.secretKey=x --set replicaCount=2 >/dev/null 2>&1; then \
		echo "replicaCount guard did not fire"; exit 1; fi
	@echo "chart OK"

manifests: ## regenerate deploy/manifests from the chart (needs helm)
	scripts/render-manifests.sh

# ---- Release ----------------------------------------------------------------
PLATFORMS := linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64

release: web ## cross-compile binaries + SHA256SUMS into dist/
	mkdir -p dist
	@for p in $(PLATFORMS); do \
		os=$${p%/*}; arch=$${p#*/}; ext=; [ $$os = windows ] && ext=.exe; \
		out=dist/kassette-$(VERSION)-$$os-$$arch$$ext; \
		echo "  $$out"; \
		CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch go build -trimpath -ldflags '$(LDFLAGS)' -o $$out ./cmd/kassette || exit 1; \
	done
	cd dist && shasum -a 256 kassette-$(VERSION)-* > SHA256SUMS
	@ls -lh dist
