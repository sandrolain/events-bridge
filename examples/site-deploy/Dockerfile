FROM golang:1.27.4-bookworm AS builder

RUN apt-get update && \
    apt-get install -y --no-install-recommends gcc g++ binutils-gold && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY go.mod go.sum ./
RUN go mod download
COPY src/ ./src/

RUN CGO_ENABLED=0 go build -o /build/events-bridge ./src
RUN mkdir -p /build/connectors && \
    for name in git docker filesystem; do \
      CGO_ENABLED=1 go build -buildmode=plugin -o "/build/connectors/${name}.so" "./src/connectors/${name}"; \
    done

FROM alpine:3.22

RUN apk add --no-cache ca-certificates tzdata docker-cli && \
    addgroup -g 1000 events && \
    adduser -D -u 1000 -G events events

WORKDIR /app
COPY --from=builder /build/events-bridge /app/events-bridge
COPY --from=builder /build/connectors /app/connectors

RUN mkdir -p /app/config && chown -R events:events /app
USER 1000:1000

ENV EB_CONFIG_FILE_PATH=/app/config/config.yaml
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["sh", "-c", "ps aux | grep events-bridge || exit 1"]
CMD ["/app/events-bridge"]
