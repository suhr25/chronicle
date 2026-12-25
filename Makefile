# Chronicle build helpers

MODULE      := github.com/suhr25/chronicle
BINARY      := chronicle
CMD         := ./cmd/chronicle
BIN_DIR     := bin

VERSION     ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT      ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
BUILD_DATE  ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)

LDFLAGS     := -s -w \
	-X $(MODULE)/internal/version.Version=$(VERSION) \
	-X $(MODULE)/internal/version.Commit=$(COMMIT) \
	-X $(MODULE)/internal/version.BuildDate=$(BUILD_DATE)

GO          ?= go
GOLANGCI    ?= golangci-lint

.PHONY: all build test test-race vet lint fmt clean

all: build

build:
	@mkdir -p $(BIN_DIR)
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/$(BINARY) $(CMD)

test:
	$(GO) test ./...

test-race:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

lint:
	$(GOLANGCI) run ./...

fmt:
	$(GO) fmt ./...
	@gofmt -w .

clean:
	rm -rf $(BIN_DIR) coverage.out coverage.html coverage.txt coverage.xml
	$(GO) clean -testcache
