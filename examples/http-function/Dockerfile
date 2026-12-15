FROM golang:1.27.4-alpine AS builder

RUN apk add --no-cache build-base binutils
WORKDIR /build
COPY go.mod go.sum ./
RUN go mod download
COPY src/ ./src/
RUN CGO_ENABLED=1 go build -o /build/events-bridge ./src
RUN mkdir -p /build/connectors && \
	for name in filesystem function git http redis; do \
		CGO_ENABLED=1 go build -buildmode=plugin -o "/build/connectors/${name}.so" "./src/connectors/${name}"; \
	done

FROM golang:1.27.4-alpine
RUN apk add --no-cache ca-certificates git nodejs npm && \
	addgroup -g 1000 events && \
	adduser -D -u 1000 -G events events && \
	mkdir -p /app/connectors /app/config /var/lib/events-bridge/functions /var/lib/events-bridge/dashboard /home/events/.cache/go-build && \
	chown -R events:events /app /var/lib/events-bridge /home/events
COPY --from=builder /build/events-bridge /app/events-bridge
COPY --from=builder /build/connectors /app/connectors
COPY examples/http-function/config.yaml /app/config/config.yaml
USER 1000:1000
WORKDIR /app
ENV EB_CONFIG_FILE_PATH=/app/config/config.yaml
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s --start-period=60s --retries=3 CMD ["/bin/sh", "-c", "kill -0 1"]
CMD ["/app/events-bridge"]
