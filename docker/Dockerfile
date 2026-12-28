# syntax=docker/dockerfile:1

# Build arguments that select stages must be declared before the first FROM.
# WITH_DOCKER_CLI=true copies the Docker CLI needed by the docker and ACP connectors.
ARG WITH_DOCKER_CLI=true
# WITH_GO_TOOLCHAIN=true runs the bridge on the Go image, so the function runner can
# build Go functions from their sources at runtime.
ARG WITH_GO_TOOLCHAIN=false

# Dashboard assets are architecture independent, so build them on the build host.
FROM --platform=$BUILDPLATFORM node:26.15.1-alpine3.25 AS dashboard-builder
WORKDIR /build/dashboard-ui
COPY dashboard-ui/package.json dashboard-ui/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci
COPY dashboard-ui/ ./
RUN npm run build

# Builds the executable and the connector plugins with the same Go toolchain and musl libc.
# Go plugins require CGO, so CGO_ENABLED=1 is used for the executable as well.
FROM golang:1.27.5-alpine AS builder

# Avoid emulated Go heap corruption when releasing pages through MADV_DONTNEED.
ENV GODEBUG=madvdontneed=0
ENV CGO_ENABLED=1

# Optional memory and parallelism tuning for small build machines. Empty means the Go default.
# Example: --build-arg GOFLAGS=-p=1 --build-arg GOMAXPROCS=1 --build-arg GOGC=30 --build-arg GOMEMLIMIT=768MiB
ARG GOFLAGS=""
ARG GOMAXPROCS=""
ARG GOGC=""
ARG GOMEMLIMIT=""

# Comma-separated connector names to build as plugins. Empty builds every connector.
ARG CONNECTORS=""

RUN apk add --no-cache gcc musl-dev git

WORKDIR /build

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY src/ ./src/
COPY sdk/ ./sdk/
COPY --from=dashboard-builder /build/src/dashboard/web/ ./src/dashboard/web/

# Strip symbols and paths identically for the executable and the plugins.
# Plugins must match the executable's package hashes, so both use the same flags.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    mkdir -p /out/connectors && \
    go build -trimpath -ldflags="-s -w" -o /out/events-bridge ./src

# Word splitting of the connector list is intended (IFS is comma and space).
# hadolint ignore=SC2086
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eu; \
    all=""; \
    for d in ./src/connectors/*/; do \
      n="$(basename "$d")"; \
      all="$all $n"; \
    done; \
    set -f; \
    if [ -n "$CONNECTORS" ]; then names="$CONNECTORS"; else names="$all"; fi; \
    IFS=', '; set -- $names; \
    [ $# -gt 0 ] || { echo "no connectors selected" >&2; exit 1; }; \
    for name in "$@"; do \
      case "$name" in *[!a-z0-9_]*) echo "invalid connector name: $name" >&2; exit 1 ;; esac; \
      [ -d "./src/connectors/$name" ] || { echo "unknown connector: $name" >&2; exit 1; }; \
      echo "Building connector plugin: $name"; \
      go build -buildmode=plugin -trimpath -ldflags="-s -w" -o "/out/connectors/$name.so" "./src/connectors/$name"; \
    done; \
    ls -lh /out/connectors/

# Docker CLI stages: the "true" stage provides the binary, the "false" stage provides an empty directory.
FROM docker:29.10.2-cli AS docker-cli-true
RUN mkdir -p /out && cp /usr/local/bin/docker /out/docker

FROM alpine:3.25.1 AS docker-cli-false
RUN mkdir -p /out

FROM docker-cli-${WITH_DOCKER_CLI} AS docker-cli

# Runtime bases: Alpine with musl libc, matching the builder used for the executable and plugins.
FROM alpine:3.25.1 AS runtime-go-false
FROM golang:1.27.5-alpine3.25 AS runtime-go-true

FROM runtime-go-${WITH_GO_TOOLCHAIN}

# Apply the security fixes published after the base image was built.
RUN apk upgrade --no-cache && \
    apk add --no-cache ca-certificates tzdata && \
    addgroup -g 1000 -S events && \
    adduser -u 1000 -S -D -H -G events events && \
    mkdir -p /app/config /app/data && \
    chown 1000:1000 /app/config /app/data

COPY --from=docker-cli /out/ /usr/local/bin/

WORKDIR /app

# Root-owned executable and plugins: plugins must not be writable by group or others.
COPY --from=builder /out/ /app/

USER 1000:1000

# Preserve CONFIG_PATH for existing deployments; EB_CONFIG_FILE_PATH takes precedence.
ENV CONFIG_PATH=/app/config/config.yaml

# Expose common ports (can be overridden based on configuration)
EXPOSE 8080
EXPOSE 8081

# Health check: the process must be running (busybox pidof).
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["pidof", "events-bridge"]

# Run the application
CMD ["/bin/sh", "-c", "if [ -z \"${EB_CONFIG_CONTENT:-}\" ] && [ -z \"${EB_CONFIG_FILE_PATH:-}\" ]; then export EB_CONFIG_FILE_PATH=\"$CONFIG_PATH\"; fi; exec /app/events-bridge"]
