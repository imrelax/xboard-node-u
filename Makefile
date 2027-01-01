# The lock describes go.mod replacements, independent of parent workspaces,
# vendored copies, overlays and alternate module files.
override export GOWORK := off
override export GOFLAGS := -mod=readonly

VERSION ?= $(shell cat VERSION 2>/dev/null || git describe --tags --always --dirty 2>/dev/null || echo dev)
.DEFAULT_GOAL := build
BUILD_TIME ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
REPOSITORY ?= $(GITHUB_REPOSITORY)
# A release and its unpacked sources share explicit metadata. Ordinary Git
# builds still carry Go's automatic VCS information for local debugging.
GO_BUILD := go build -trimpath
ifdef COMMIT
GO_BUILD += -buildvcs=false
else
COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
endif
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.buildTime=$(BUILD_TIME) -X main.commit=$(COMMIT)
XBCTL_LDFLAGS := $(LDFLAGS) -X main.releaseRepository=$(REPOSITORY)
BUILD_TAGS := with_quic with_utls with_wireguard with_clash_api http2legacy

.PHONY: prepare verify-prepared
verify-prepared:
	go run ./scripts/verify-prepared

prepare:
	go run ./scripts/prepare-singbox.go
	go run ./scripts/prepare-xray
	go run ./scripts/prepare-transports
	go run ./scripts/verify-prepared

.PHONY: build build-prepared clean test test-xray-patches docker install build-linux build-linux-arm64 build-all

# Build for current platform
build: prepare
build build-prepared:
	go run ./scripts/verify-prepared -packages "$(BUILD_TAGS)"
	$(GO_BUILD) -ldflags "$(LDFLAGS)" -tags "$(BUILD_TAGS)" -o xboard-node ./cmd/xboard-node
	$(GO_BUILD) -ldflags "$(XBCTL_LDFLAGS)" -o xbctl ./cmd/xbctl

# Build for Linux amd64
build-linux: prepare
	go run ./scripts/verify-prepared -packages "$(BUILD_TAGS)" -os linux -arch amd64
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO_BUILD) -ldflags "$(LDFLAGS)" -tags "$(BUILD_TAGS)" -o xboard-node-linux-amd64 ./cmd/xboard-node
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO_BUILD) -ldflags "$(XBCTL_LDFLAGS)" -o xbctl-linux-amd64 ./cmd/xbctl

# Build for Linux arm64
build-linux-arm64: prepare
	go run ./scripts/verify-prepared -packages "$(BUILD_TAGS)" -os linux -arch arm64
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 $(GO_BUILD) -ldflags "$(LDFLAGS)" -tags "$(BUILD_TAGS)" -o xboard-node-linux-arm64 ./cmd/xboard-node
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 $(GO_BUILD) -ldflags "$(XBCTL_LDFLAGS)" -o xbctl-linux-arm64 ./cmd/xbctl

# Build all platforms
build-all: build-linux

# The replaced Xray module is outside the main module's ./... patterns.
test-xray-patches: prepare
	go run ./scripts/verify-prepared -packages "$(BUILD_TAGS)"
	go run ./scripts/test-xray-patches -tags "$(BUILD_TAGS)"

test: test-xray-patches
	go test -tags "$(BUILD_TAGS)" -v -race -count=1 ./internal/... ./cmd/... ./scripts/...
	go test -mod=readonly -tags "$(BUILD_TAGS)" -v -race -count=2 -run '^(TestPreparedRuleSetKeepsConcurrentRefresh|TestRuleSetCacheReadsOlderRecords|TestPublishedCachePrecedesUpdater|TestConfirmedMemorySnapshot304AndRejectedResponses|TestLocalWatch.*)$$' github.com/sagernet/sing-box/experimental/cachefile github.com/sagernet/sing-box/route/rule

# Clean build artifacts
clean:
	rm -f xboard-node xbctl xboard-node-linux-* xbctl-linux-*

# Build Docker image
docker:
	docker build --build-arg VERSION="$(VERSION)" --build-arg COMMIT="$(COMMIT)" --build-arg BUILD_TIME="$(BUILD_TIME)" -t xboard-node:$(VERSION) -t xboard-node:latest .

# Install to system (single node, legacy compat)
install: build
	sudo cp xboard-node /usr/local/bin/
	sudo cp xbctl /usr/local/bin/
	sudo mkdir -p /etc/xboard-node
	@if [ ! -f /etc/xboard-node/config.yml ]; then \
		sudo cp config.yml.example /etc/xboard-node/config.yml; \
		echo "Config copied to /etc/xboard-node/config.yml - please edit it"; \
	fi
