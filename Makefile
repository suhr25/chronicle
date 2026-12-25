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
DOCKER      ?= docker
COMPOSE     ?= docker compose
IMAGE       ?= chronicle:local

.PHONY: all build test race test-race vet lint fmt bench run demo-load \
	docker-build docker-up docker-down clean

all: build

build:
	@mkdir -p $(BIN_DIR)
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/$(BINARY) $(CMD)

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

test-race: race

vet:
	$(GO) vet ./...

lint:
	$(GOLANGCI) run ./...

fmt:
	$(GO) fmt ./...
	@gofmt -w .

bench:
	$(GO) test -bench=. -benchmem -benchtime=250ms ./internal/loadgen

run: build
	./$(BIN_DIR)/$(BINARY) serve --config configs/chronicle.example.yaml

demo-load: build
	./$(BIN_DIR)/$(BINARY) bench --protocol http --url http://localhost:8080 --duration 15s

docker-build:
	$(DOCKER) build \
		--build-arg VERSION=$(VERSION) \
		--build-arg COMMIT=$(COMMIT) \
		--build-arg BUILD_DATE=$(BUILD_DATE) \
		-t $(IMAGE) .

docker-up:
	$(COMPOSE) up --build -d

docker-down:
	$(COMPOSE) down

clean:
	rm -rf $(BIN_DIR) coverage.out coverage.html coverage.txt coverage.xml
	$(GO) clean -testcache
