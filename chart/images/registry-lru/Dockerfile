# syntax=docker/dockerfile:1

ARG GO_VERSION=1.25.9
ARG ALPINE_VERSION=3.23

FROM golang:${GO_VERSION}-alpine${ALPINE_VERSION} AS build
RUN apk add --no-cache git
WORKDIR /src

# Distribution v3.1.1 plus the two reviewed shared-blob/cache-hit fixes from
# upstream PR #4872. Pin every source commit so rebuilding cannot silently pick
# up a changed branch or release tag.
ARG DISTRIBUTION_COMMIT=9a8d98b679740cd514aa7e7d84d23d442a5ef54c
ARG SHARED_BLOB_FIX_COMMIT=4ad635638560d19668195e81779684092563b40c
ARG RECONCILE_FIX_COMMIT=c0dabf2bb0a75e3f777a2625db7f754c12746888
# Fetch the pinned second fix and its two ancestors directly. The PR head can
# be force-pushed, so fetching refs/pull/4872/head is not reproducible. At
# depth=2 Git treats the first fix as a root and cherry-pick conflicts.
RUN git init . \
    && git remote add origin https://github.com/distribution/distribution.git \
    && git fetch --depth=1 origin ${DISTRIBUTION_COMMIT} \
    && git checkout --detach FETCH_HEAD \
    && git fetch --depth=3 origin ${RECONCILE_FIX_COMMIT} \
    && git -c user.name=registry-lru-build \
      -c user.email=registry-lru-build@localhost \
      cherry-pick ${SHARED_BLOB_FIX_COMMIT} ${RECONCILE_FIX_COMMIT}

COPY watermark-lru.patch /tmp/watermark-lru.patch
RUN git apply --check /tmp/watermark-lru.patch \
    && git apply /tmp/watermark-lru.patch

COPY multi-upstream-shared-cas.patch /tmp/multi-upstream-shared-cas.patch
RUN git apply --check /tmp/multi-upstream-shared-cas.patch \
    && git apply /tmp/multi-upstream-shared-cas.patch

COPY concurrent-cache-reads.patch /tmp/concurrent-cache-reads.patch
RUN git apply --check /tmp/concurrent-cache-reads.patch \
    && git apply /tmp/concurrent-cache-reads.patch

COPY concurrent-scheduler-state.patch /tmp/concurrent-scheduler-state.patch
RUN git apply --check /tmp/concurrent-scheduler-state.patch \
    && git apply /tmp/concurrent-scheduler-state.patch

RUN CGO_ENABLED=0 go test ./registry/proxy/scheduler ./registry/storage/driver/filesystem ./configuration \
    && CGO_ENABLED=0 go test ./registry/proxy -run 'TestProxyStore|TestProxyStoreServeBlobTouchesScheduler|TestProxyStoreServeBlobAllowsConcurrentCacheHits|TestProxyUpstreamRoutingAndLocalNamespace' \
    && CGO_ENABLED=0 go build -mod=vendor -trimpath \
      -ldflags '-s -w -X github.com/distribution/distribution/v3/version.version=3.1.1-multiupstream.3' \
      -o /out/registry ./cmd/registry

FROM registry:3.1.1
COPY --from=build /out/registry /bin/registry
LABEL org.opencontainers.image.title="Distribution pull-through cache with disk-watermark LRU" \
      org.opencontainers.image.version="3.1.1-multiupstream.3" \
      org.opencontainers.image.source="https://github.com/distribution/distribution"
