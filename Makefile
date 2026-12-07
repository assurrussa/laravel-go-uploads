.DEFAULT_GOAL := help

GO ?= go
GO_SHARED_CACHE_ROOT ?= $(HOME)/dev/projects/.cache/go
GOCACHE ?= $(GO_SHARED_CACHE_ROOT)/build
GOMODCACHE ?= $(GO_SHARED_CACHE_ROOT)/mod
GOLANGCI_LINT_CACHE ?= $(GO_SHARED_CACHE_ROOT)/lint
export GOCACHE GOMODCACHE GOLANGCI_LINT_CACHE

GOLANGCI_LINT_VERSION ?= v2.15.0
GOLANGCI_LINT_DIR ?= .cache/tools/golangci-lint/$(GOLANGCI_LINT_VERSION)
GOLANGCI_LINT ?= $(or $(wildcard $(GOLANGCI_LINT_DIR)/golangci-lint),golangci-lint)
GO_PACKAGES := ./...
GO_FORMAT_PATHS := .

.PHONY: help check lint-install test vet tidy generate fmt fmt-check lint lint-fix

help:
	@printf '%s\n' \
	  'Local Go checks: check (fmt-check, lint, vet, test)' \
	  'Individual checks: fmt-check, lint, vet, test' \
	  'Install golangci-lint $(GOLANGCI_LINT_VERSION): lint-install' \
	  'Fix or update Go files: fmt, lint-fix, tidy, generate'

check: fmt-check lint vet test

lint-install:
	GOBIN="$(abspath $(GOLANGCI_LINT_DIR))" $(GO) install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

test:
	$(GO) test $(GO_PACKAGES)

vet:
	$(GO) vet $(GO_PACKAGES)

tidy:
	$(GO) mod tidy

generate:
	$(GO) generate $(GO_PACKAGES)

fmt:
	$(GOLANGCI_LINT) fmt $(GO_FORMAT_PATHS)

fmt-check:
	$(GOLANGCI_LINT) fmt --diff $(GO_FORMAT_PATHS)

lint:
	$(GOLANGCI_LINT) run -v --timeout=5m $(GO_PACKAGES)

lint-fix:
	$(GOLANGCI_LINT) run -v --fix --timeout=5m $(GO_PACKAGES)
