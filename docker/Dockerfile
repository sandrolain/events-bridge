# syntax=docker/dockerfile:1

# Dashboard assets are architecture independent, so build them on the build host.
FROM --platform=$BUILDPLATFORM node:26.15.1-alpine3.25 AS dashboard-builder
WORKDIR /build/dashboard-ui
COPY dashboard-ui/package.json dashboard-ui/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci
COPY dashboard-ui/ ./
RUN npm run build

# Licence texts of the npm packages in the dashboard bundle, read from the lockfile.
RUN mkdir -p /licences && \
    node scripts/third-party-notices.mjs --out /licences/THIRD_PARTY_NOTICES-npm.txt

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
# The licence notices tool is a separate module, so the service build does not compile it.
COPY docker/notices/ /notices/

# Strip symbols and paths identically for the executable and the plugins.
# Plugins must match the executable's package hashes, so both use the same flags.
# Word splitting of the connector list is intended (IFS is comma and space).
# The licence notices list the packages of the executable and of the selected plugins.
# hadolint ignore=SC2086
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eu; \
    mkdir -p /out/connectors; \
    all=""; \
    for d in ./src/connectors/*/; do \
      n="$(basename "$d")"; \
      all="$all $n"; \
    done; \
    set -f; \
    if [ -n "$CONNECTORS" ]; then names="$CONNECTORS"; else names="$all"; fi; \
    IFS=', '; set -- $names; \
    [ $# -gt 0 ] || { echo "no connectors selected" >&2; exit 1; }; \
    packages="./src"; \
    for name in "$@"; do \
      case "$name" in *[!a-z0-9_]*) echo "invalid connector name: $name" >&2; exit 1 ;; esac; \
      [ -d "./src/connectors/$name" ] || { echo "unknown connector: $name" >&2; exit 1; }; \
      echo "Building connector plugin: $name"; \
      go build -buildmode=plugin -trimpath -ldflags="-s -w" -o "/out/connectors/$name.so" "./src/connectors/$name"; \
      packages="$packages ./src/connectors/$name"; \
    done; \
    ls -lh /out/connectors/; \
    go -C /notices build -trimpath -o /usr/local/bin/notices .; \
    notices -title "Third-party notices for the Go modules of the Events Bridge executable and connector plugins" \
      -out /out/THIRD_PARTY_NOTICES-go.txt $packages

# Version and commit reported by --version. They are set after the plugins, so that a new commit
# does not rebuild them, and only in a package of the executable that plugins never import.
ARG VERSION=""
ARG COMMIT=""
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    pkg=github.com/sandrolain/events-bridge/src/version && \
    go build -trimpath -ldflags="-s -w -X $pkg.version=$VERSION -X $pkg.commit=$COMMIT" -o /out/events-bridge ./src

# Docker CLI, used by the docker and ACP connectors and the function manager.
FROM docker:29.10.2-cli AS docker-cli

# Source of the Docker CLI at the tag of the CLI image above. The image has only the binary, so the
# licence texts come from the source of the same tag. Its vendor/ directory names the modules.
# The source has vendor.mod instead of go.mod, as in its own scripts, so go.mod links to it.
FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine3.25 AS docker-cli-notices

ARG TARGETOS
ARG TARGETARCH

ENV DOCKER_CLI_VERSION=v29.10.2
ENV DOCKER_CLI_COMMIT=57d3ebd50e85d419aea23dcbab0d012e0863e930

RUN apk add --no-cache git && \
    git clone --quiet --depth 1 --branch "$DOCKER_CLI_VERSION" https://github.com/docker/cli.git /cli && \
    test "$(git -C /cli rev-parse HEAD)" = "$DOCKER_CLI_COMMIT"

COPY docker/notices/ /notices/

# The CLI is built without cgo, and the notices list the packages of cmd/docker for the target.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    ln -s vendor.mod /cli/go.mod && \
    go -C /notices build -trimpath -o /usr/local/bin/notices . && \
    mkdir -p /licences && \
    CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" GOFLAGS=-mod=vendor \
      notices -dir /cli -vendor -title "Third-party notices for the Go modules of the Docker CLI" \
        -out /licences/THIRD_PARTY_NOTICES-docker-cli.txt ./cmd/docker

# buildx plugin of the Docker CLI, used by the function manager. The published 0.39.1 has fixable
# high vulnerabilities in the Go standard library and in two modules, so it is built here with the
# fixed versions. Copy the published plugin from the Docker CLI image again when a release fixes them.
# It needs no CGO, so it is cross-compiled on the build host.
FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine3.25 AS buildx-builder

ARG TARGETOS
ARG TARGETARCH
ARG GOFLAGS=""
ARG GOMAXPROCS=""
ARG GOGC=""
ARG GOMEMLIMIT=""

ENV BUILDX_VERSION=v0.39.1
ENV BUILDX_COMMIT=334b63fe2bb0f0e89a8fd067704a0d113f57ec25

RUN apk add --no-cache git && \
    git clone --quiet --depth 1 --branch "$BUILDX_VERSION" https://github.com/docker/buildx.git /buildx && \
    test "$(git -C /buildx rev-parse HEAD)" = "$BUILDX_COMMIT"

COPY docker/notices/ /notices/

WORKDIR /buildx

# The ".m" suffix of the revision marks modified sources, as in the Dockerfile of buildx.
# The notices list the modules of the modified build, with the same target and flags.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go get golang.org/x/net@v0.64.0 github.com/moby/go-archive@v0.3.0 && \
    pkg=github.com/docker/buildx/version && \
    CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build -mod=mod -trimpath \
      -ldflags="-s -w -X $pkg.Package=github.com/docker/buildx -X $pkg.Version=$BUILDX_VERSION -X $pkg.Revision=$BUILDX_COMMIT.m" \
      -o /out/docker-buildx ./cmd/buildx && \
    go -C /notices build -trimpath -o /usr/local/bin/notices . && \
    mkdir -p /licences && \
    CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" GOFLAGS=-mod=mod \
      notices -title "Third-party notices for the Go modules of Docker Buildx" \
        -out /licences/THIRD_PARTY_NOTICES-buildx.txt ./cmd/buildx

# Runtime base: Alpine with musl libc, matching the builder used for the executable and plugins.
FROM alpine:3.25.1

# Apply the security fixes published after the base image was built.
# A new named volume copies the owner and mode of the socket directory from the image.
# The home directory holds the state that the Docker CLI and buildx write.
RUN apk upgrade --no-cache && \
    apk add --no-cache ca-certificates tzdata && \
    addgroup -g 1000 -S events && \
    adduser -u 1000 -S -D -h /home/events -G events events && \
    mkdir -p /app/config /app/data /run/events-bridge/functions && \
    chown 1000:1000 /app/config /app/data /run/events-bridge/functions && \
    chmod 0700 /run/events-bridge/functions

COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
# The CLI finds plugins in this directory for every user.
COPY --from=buildx-builder /out/docker-buildx /usr/local/libexec/docker/cli-plugins/docker-buildx

WORKDIR /app

# Root-owned executable and plugins: plugins must not be writable by group or others.
COPY --from=builder /out/ /app/
COPY --chmod=0755 docker/entrypoint.sh /app/entrypoint.sh
COPY --chmod=0644 docker/THIRD_PARTY_NOTICES.txt /app/THIRD_PARTY_NOTICES.txt
# Licence texts generated from the sources during the build, next to the notices above.
COPY --chmod=0644 --from=docker-cli-notices /licences/THIRD_PARTY_NOTICES-docker-cli.txt /app/THIRD_PARTY_NOTICES-docker-cli.txt
COPY --chmod=0644 --from=buildx-builder /licences/THIRD_PARTY_NOTICES-buildx.txt /app/THIRD_PARTY_NOTICES-buildx.txt
COPY --chmod=0644 --from=dashboard-builder /licences/THIRD_PARTY_NOTICES-npm.txt /app/THIRD_PARTY_NOTICES-npm.txt

USER 1000:1000

# Preserve CONFIG_PATH for existing deployments; EB_CONFIG_FILE_PATH takes precedence.
ENV CONFIG_PATH=/app/config/config.yaml

# Expose common ports (can be overridden based on configuration)
EXPOSE 8080
EXPOSE 8081

# Health check: the process must be running (busybox pidof).
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["pidof", "events-bridge"]

# Without arguments, or with flags or "function-manager", the script runs events-bridge.
# Anything else is run as given.
ENTRYPOINT ["/app/entrypoint.sh"]

# Declared last, so that a new commit does not invalidate the layers above.
ARG VERSION=""
ARG COMMIT=""
LABEL org.opencontainers.image.title="events-bridge" \
      org.opencontainers.image.source="https://github.com/sandrolain/events-bridge" \
      org.opencontainers.image.version="${VERSION:-dev}" \
      org.opencontainers.image.revision="${COMMIT:-unknown}"
