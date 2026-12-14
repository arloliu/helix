# Makefile for helix project
# Usage: make [target]

# Configuration
TEST_TIMEOUT    ?= 6m
LINT_TIMEOUT    ?= 3m
COVERAGE_DIR    := ./.coverage
COVERAGE_OUT    := $(COVERAGE_DIR)/coverage.out
COVERAGE_HTML   := $(COVERAGE_DIR)/coverage.html

# Source files
ALL_GO_FILES    := $(shell find . -name "*.go" -not -path "./vendor/*")
TEST_DIRS       := $(sort $(dir $(shell find . -name "*_test.go" -not -path "./vendor/*" -not -path "./internal/test/integration/*" -not -path "./internal/test/e2e/*")))
INTEGRATION_DIR := ./internal/test/integration/...
E2E_DIR         := ./internal/test/e2e/...
E2E_TIMEOUT     ?= 30m
E2E_MULTINODE_RUN ?= TestS_TwoNode
SIM_PROFILE     ?= quick
SIM_CONFIG      ?= internal/test/simulation/configs/quick.yaml
LATEST_GIT_TAG  := $(shell git describe --tags --abbrev=0 2>/dev/null || echo "v0.0.0")

# golangci-lint is pinned in mise.toml; `mise install` puts that version on PATH.
GOLANGCI ?= golangci-lint

# Default target
.DEFAULT_GOAL := help

.PHONY: help test test-unit test-integration test-all test-quick test-e2e test-e2e-multinode test-simulation clean-test-results
.PHONY: coverage coverage-html
.PHONY: lint fmt vet
.PHONY: generate gomod-tidy clean ci

## help: Show this help message
help:
	@echo "Available targets:" && \
	grep -E '^## ' $(MAKEFILE_LIST) | sed 's/^## /  /'

##@ Testing

## test: Run unit and integration tests with race detector (Docker required)
test: test-all

## test-unit: Run only unit tests (no Docker; test also runs the integration suite)
test-unit: clean-test-results
	@echo "Running unit tests..."
	@CGO_ENABLED=1 go test $(TEST_DIRS) -count=1 -timeout=$(TEST_TIMEOUT) -race

## test-integration: Run only integration tests
test-integration: clean-test-results
	@echo "Running integration tests..."
	@CGO_ENABLED=1 go test $(INTEGRATION_DIR) -count=1 -v -timeout=$(TEST_TIMEOUT) -race

## test-all: Run unit and integration tests
test-all: clean-test-results
	@echo "Running all tests (unit + integration)..."
	@echo "==> Running unit tests..."
	@CGO_ENABLED=1 go test $(TEST_DIRS) -count=1 -timeout=$(TEST_TIMEOUT) -race
	@echo "==> Running integration tests..."
	@CGO_ENABLED=1 go test $(INTEGRATION_DIR) -count=1 -v -timeout=$(TEST_TIMEOUT) -race
	@echo "All tests passed!"

## test-quick: Run unit tests without race detection (faster)
test-quick: clean-test-results
	@echo "Running unit tests without race detection..."
	@CGO_ENABLED=0 go test $(TEST_DIRS) -count=1 -short -timeout=$(TEST_TIMEOUT)

## test-e2e: Run container-kill end-to-end tests (Docker required, build tag 'e2e')
test-e2e: clean-test-results
	@echo "Running e2e/cql container-lifecycle tests (Docker required)..."
	@# -race is intentionally omitted: e2e tests run live containers and
	@# the wall-clock cost (~3 min) is dominated by container I/O, not Go
	@# code. Race detection adds significant overhead and the tests do not
	@# exercise concurrency-sensitive paths beyond what unit/integration cover.
	@CGO_ENABLED=1 go test -tags e2e $(E2E_DIR) -count=1 -v -timeout=$(E2E_TIMEOUT)

## test-e2e-multinode: Run the two-node cluster e2e scenario (Docker required, build tags 'e2e multinode')
test-e2e-multinode: clean-test-results
	@echo "Running the two-node e2e/cql scenario (Docker required)..."
	@# -run keeps this to the two-node scenario: the rest of the e2e suite
	@# is already covered by test-e2e and takes about eleven minutes.
	@CGO_ENABLED=1 go test -tags "e2e multinode" $(E2E_DIR) -count=1 -v -timeout=$(E2E_TIMEOUT) -run '$(E2E_MULTINODE_RUN)'

## test-simulation: Run the dual-cluster simulation harness (Docker required; SIM_PROFILE, SIM_CONFIG)
test-simulation:
	@echo "Running simulation profile '$(SIM_PROFILE)' with $(SIM_CONFIG) (Docker required)..."
	@go run ./internal/test/simulation/cmd/main.go -profile $(SIM_PROFILE) -config $(SIM_CONFIG)

## coverage: Generate test coverage report (unit packages only)
coverage: clean-test-results
	@mkdir -p $(COVERAGE_DIR)
	@echo "Generating coverage report..."
	@go test $(TEST_DIRS) -coverprofile=$(COVERAGE_OUT) -covermode=atomic -timeout=$(TEST_TIMEOUT)
	@go tool cover -func=$(COVERAGE_OUT) | tail -1

## coverage-html: Generate HTML coverage report and open in browser
coverage-html: coverage
	@echo "Generating HTML coverage report..."
	@go tool cover -html=$(COVERAGE_OUT) -o $(COVERAGE_HTML)
	@echo "Coverage report generated: $(COVERAGE_HTML)"

## clean-test-results: Clean test artifacts
clean-test-results:
	@rm -f test.log *.pprof
	@rm -rf $(COVERAGE_DIR)
	@go clean -testcache

##@ Code Quality

## lint: Run golangci-lint (version pinned in mise.toml)
lint:
	@echo "Running linters..."
	@$(GOLANGCI) run --timeout=$(LINT_TIMEOUT)

## fmt: Format code
fmt:
	@echo "Formatting code..."
	@gofmt -s -w .
	@if command -v goimports >/dev/null 2>&1; then \
		goimports -w $(ALL_GO_FILES); \
	else \
		echo "Note: goimports not installed. Run 'go install golang.org/x/tools/cmd/goimports@latest' for import formatting."; \
	fi

## vet: Run go vet
vet:
	@echo "Running go vet..."
	@go vet ./...

##@ Build & Dependencies

## generate: Run go generate for code generation (msgp, etc.)
generate:
	@echo "Running go generate..."
	@go generate ./...

## gomod-tidy: Tidy go.mod and go.sum
gomod-tidy:
	@echo "Tidying go modules..."
	@go mod tidy
	@go mod verify

##@ Cleanup

## clean: Clean all build artifacts and caches
clean: clean-test-results
	@echo "Cleaning build artifacts..."
	@go clean -cache
	@rm -rf dist/ bin/

##@ CI/CD

## ci: Run all CI checks (lint, vet, test, coverage)
ci: lint vet test-all coverage

.PHONY: update-pkg-cache
update-pkg-cache:
	@echo "Updating package cache with latest git tag: $(LATEST_GIT_TAG)"
	@curl -sf https://proxy.golang.org/github.com/arloliu/helix/@v/$(LATEST_GIT_TAG).info > /dev/null || \
		echo "Warning: Failed to update package cache"
