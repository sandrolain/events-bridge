# syntax=docker/dockerfile:1
FROM node:26.15.1-alpine3.25 AS dashboard-builder
WORKDIR /build/dashboard-ui
COPY dashboard-ui/package.json dashboard-ui/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci
COPY dashboard-ui/ ./
RUN npm run build

# Build stage - Using Debian for better toolchain support (includes gold linker)
FROM golang:1.27.5-bookworm AS builder

# Avoid emulated Go heap corruption when releasing pages through MADV_DONTNEED.
ENV GODEBUG=madvdontneed=0

# Install build dependencies
RUN rm -f /etc/apt/apt.conf.d/docker-clean
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    apt-get update && \
    apt-get install -y --no-install-recommends \
    git \
    make \
    gcc \
    g++ \
    binutils-gold

# Set working directory
WORKDIR /build

# Copy go mod files
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

# Copy source code
COPY src/ ./src/
COPY --from=dashboard-builder /build/src/dashboard/web/ ./src/dashboard/web/

# Build the main application (CGO not needed for main app)
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -o events-bridge ./src

# Build connector plugins (CGO required for buildmode=plugin)
SHELL ["/bin/bash", "-o", "pipefail", "-c"]
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    mkdir -p /build/connectors && \
    echo "Building connector plugins..." && \
    for d in ./src/connectors/*; do \
      [ -d "$d" ] || continue; \
      name="$(basename "$d")"; \
      out="/build/connectors/${name}.so"; \
      echo "Building plugin: $name"; \
      if CGO_ENABLED=1 go build -buildmode=plugin -o "$out" "$d" 2>&1; then \
        echo "  ✓ $name.so built successfully ($(du -h "$out" | cut -f1))"; \
      else \
        echo "  ✗ $name.so build failed (may not be a plugin)"; \
      fi \
    done && \
    echo "Plugin build summary:" && \
    ls -lh /build/connectors/ || echo "No plugins built"

# Runtime stage
FROM alpine:3.25.1

# Install runtime dependencies
RUN --mount=type=cache,target=/var/cache/apk \
    apk --cache-dir /var/cache/apk add ca-certificates tzdata

# Create non-root user
RUN addgroup -g 1000 events && \
    adduser -D -u 1000 -G events events

# Set working directory
WORKDIR /app

# Copy binary and plugins from builder
COPY --from=builder /build/events-bridge /app/
COPY --from=builder /build/connectors /app/connectors/

# Create config directory
RUN mkdir -p /app/config && \
    chown -R events:events /app

# Switch to non-root user
USER 1000:1000

# Default config path (can be overridden)
ENV CONFIG_PATH=/app/config/config.yaml

# Expose common ports (can be overridden based on configuration)
EXPOSE 8080
EXPOSE 8081

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["CMD-SHELL", "ps aux | grep events-bridge || exit 1"]

# Run the application
CMD ["/bin/sh", "-c", "/app/events-bridge --config ${CONFIG_PATH}"]
