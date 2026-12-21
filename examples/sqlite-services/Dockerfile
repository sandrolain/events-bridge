FROM golang:1.27.5-alpine3.25 AS builder
RUN apk add --no-cache build-base
WORKDIR /build
COPY go.mod go.sum ./
RUN go mod download
COPY src/ ./src/
RUN CGO_ENABLED=1 go build -o /build/events-bridge ./src
RUN mkdir -p /build/connectors && \
	for name in http es5 sqlite; do \
		CGO_ENABLED=1 go build -buildmode=plugin -o "/build/connectors/${name}.so" "./src/connectors/${name}"; \
	done

FROM alpine:3.25.1
RUN apk add --no-cache ca-certificates && mkdir -p /app/connectors /app/config /data
COPY --from=builder /build/events-bridge /app/events-bridge
COPY --from=builder /build/connectors /app/connectors
COPY examples/sqlite-services/config.yaml /app/config/config.yaml
COPY examples/sqlite-services/lookup.js /app/lookup.js
ENV EB_CONFIG_FILE_PATH=/app/config/config.yaml
CMD ["/app/events-bridge"]
