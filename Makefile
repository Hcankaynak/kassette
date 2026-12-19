# Kassette build targets. More (lint, docker, helm-lint, release) arrive in later steps.
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)
BIN := bin/kassette

.PHONY: build web go test test-go test-web run dev kafka-up kafka-down

build: web go

web:
	cd web && npm ci --no-audit --no-fund && npm run build

go:
	CGO_ENABLED=0 go build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN) ./cmd/kassette

test: test-go test-web

test-go:
	go vet ./...
	go test ./...

test-web:
	cd web && npm run typecheck && npm test

# Run the server with a throwaway dev secret key and ./data.
run: go
	KASSETTE_SECRET_KEY=$${KASSETTE_SECRET_KEY:-ZGV2LW9ubHktc2VjcmV0LWtleS0zMi1ieXRlcyEhISE=} $(BIN) serve --data ./data

# Frontend dev server with hot reload (proxies /api to :8080; run `make run` too).
dev:
	cd web && npm run dev

kafka-up:
	docker compose -f deploy/compose/docker-compose.yml up -d --wait kafka

kafka-down:
	docker compose -f deploy/compose/docker-compose.yml down
