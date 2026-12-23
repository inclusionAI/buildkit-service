BATCH_BINARY  := ./bin/buildctl-batch
BATCH_PKG     := ./cmd/buildctl-batch
DAEMON_BINARY := ./bin/buildctl-daemon
DAEMON_PKG    := ./cmd/buildctl-daemon
BINARIES      := $(BATCH_BINARY) $(DAEMON_BINARY)
GO            ?= $(or $(wildcard /usr/local/go/bin/go),go)
GOARCH        ?= $(shell $(GO) env GOARCH)
GOOS          ?= linux
TAGS          ?= netgo,osusergo

CGO_ENABLED := 1
LDFLAGS     := -linkmode external -extldflags '-static'

# Cross-compile support: choose the target C compiler explicitly.
ifeq ($(GOARCH),amd64)
	CC := x86_64-linux-gnu-gcc
else ifeq ($(GOARCH),arm64)
	CC := cc
else
	CC := cc
endif

.PHONY: all clean buildctl-batch buildctl-daemon

all: buildctl-batch buildctl-daemon

buildctl-batch:
	mkdir -p $(dir $(BATCH_BINARY))
	CGO_ENABLED=$(CGO_ENABLED) GOOS=$(GOOS) GOARCH=$(GOARCH) CC=$(CC) \
		$(GO) build -tags '$(TAGS)' -ldflags "$(LDFLAGS)" -o $(BATCH_BINARY) $(BATCH_PKG)

buildctl-daemon:
	mkdir -p $(dir $(DAEMON_BINARY))
	CGO_ENABLED=$(CGO_ENABLED) GOOS=$(GOOS) GOARCH=$(GOARCH) CC=$(CC) \
		$(GO) build -tags '$(TAGS)' -ldflags "$(LDFLAGS)" -o $(DAEMON_BINARY) $(DAEMON_PKG)

clean:
	rm -f $(BINARIES)

# Use the same tracked files locally and in CI, including names with spaces.
.PHONY: fmt fmt-check
fmt:
	@bash -o pipefail -c 'git ls-files -z -- "*.go" | xargs -0 gofmt -w'

fmt-check:
	@files=$$(bash -o pipefail -c 'git ls-files -z -- "*.go" | xargs -0 gofmt -l') || exit 1; \
	if [ -n "$$files" ]; then \
		printf 'Run make fmt to format:\n%s\n' "$$files" >&2; exit 1; \
	fi
