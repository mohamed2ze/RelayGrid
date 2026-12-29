.PHONY: web-build build generate generated-check docker-build test test-race test-integration lint vuln demo-up demo-burst demo-down verify

SQLC_VERSION := v1.30.0
GOVULNCHECK_VERSION := v1.1.4
GOLANGCI_VERSION := v2.5.0
BUF_VERSION := v1.66.1
PROTOC_GEN_GO_VERSION := v1.36.12
PROTOC_GEN_GO_GRPC_VERSION := v1.6.1

web-build:
	pnpm --dir web install --frozen-lockfile || pnpm --dir web install
	pnpm --dir web build

generate:
	go run github.com/sqlc-dev/sqlc/cmd/sqlc@$(SQLC_VERSION) generate
	mkdir -p bin/tools
	GOBIN=$(CURDIR)/bin/tools go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	GOBIN=$(CURDIR)/bin/tools go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)
	PATH=$(CURDIR)/bin/tools:$$PATH go run github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION) generate

generated-check: generate
	git diff --exit-code -- internal/db internal/gen

docker-build:
	docker build --target relay-api -t relaygrid-relay-api:local .
	docker build --target relay-worker -t relaygrid-relay-worker:local .
	docker build --target mock-sink -t relaygrid-mock-sink:local .
	docker build --target relayctl -t relaygrid-relayctl:local .

build: web-build
	go build -o bin/relay-api ./cmd/relay-api
	go build -o bin/relay-worker ./cmd/relay-worker
	go build -o bin/relayctl ./cmd/relayctl
	go build -o bin/mock-sink ./cmd/mock-sink
	go build -o bin/healthcheck ./cmd/healthcheck

test: web-build
	go test -race -coverprofile=coverage.out ./internal/... ./cmd/...
	grep -v -E 'internal/db/|internal/gen/' coverage.out > coverage.filtered.out
	go tool cover -func=coverage.filtered.out | tail -n 1
	rm -f coverage.filtered.out

test-race: web-build
	go test -race -count=1 ./internal/... ./cmd/...

test-integration: web-build
	go test -race -tags=integration -v -timeout=5m ./tests/integration/...

lint: web-build
	go vet ./...
	go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_VERSION) run ./...
	pnpm --dir web typecheck
	pnpm --dir web lint

vuln:
	go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...
	pnpm --dir web audit --audit-level=high

demo-up:
	docker compose up -d --build --wait
	./scripts/demo-seed.sh

demo-burst:
	./scripts/demo-burst.sh

demo-down:
	docker compose down

verify: lint test vuln
	pnpm --dir web test
	pnpm --dir web test:e2e
	docker compose config --quiet
