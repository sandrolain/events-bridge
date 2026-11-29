# Events Bridge

A flexible, plugin-based event streaming platform for integrating and transforming messages across different protocols and data sources.

## Overview

Events Bridge enables you to:

- **Consume** events from a source (HTTP, MQTT, NATS, Kafka, Redis, PostgreSQL, CoAP, Git, etc.)
- **Transform** messages through one or more runners (WASM, ES5, Expr, JSONLogic, GPT)
- **Publish** events to a target using the same variety of protocols

All through a simple YAML configuration file.

## Quick Start

```sh
# 1. Build the project
go build -o bin/events-bridge ./src

# 2. Create a simple configuration
cat > config.yaml << EOF
source:
  type: "http"
  buffer: 100
  options:
    address: "0.0.0.0:8080"
    method: "POST"
    path: "/webhook"

runners:
  - type: "http"
    routines: 5
    options:
      url: "http://localhost:9090/receive"
      method: "POST"
EOF

# 3. Run the bridge
export EB_CONFIG_FILE_PATH=config.yaml
./bin/events-bridge

# 4. Send a test message
curl -X POST http://localhost:8080/webhook \
  -H "Content-Type: application/json" \
  -d '{"message": "Hello Events Bridge!"}'
```

## Architecture

The application follows a **Source → Runner(s) → Target** pipeline:

```mermaid
flowchart LR
    Start([Start]) --> LoadConfig[Load YAML Configuration]
    LoadConfig --> InitSource[Initialize Source Plugin]
    InitSource --> InitRunners{Runners<br/>Configured?}
    
    InitRunners -->|Yes| LoadRunners[Load Runner Plugins]
    InitRunners -->|No| InitTarget
    
    LoadRunners --> InitTarget[Initialize Target Plugin]
    
    InitTarget --> ProduceMsg[Source Produces Messages]
    ProduceMsg --> MsgBuffer[(Message Buffer)]
    
    MsgBuffer --> CheckRunners{Has<br/>Runners?}
    
    CheckRunners -->|No| CheckTarget{Has<br/>Target?}
    CheckRunners -->|Yes| EvalIf{Evaluate<br/>If Condition}
    
    EvalIf -->|False| NextRunner
    EvalIf -->|True| ProcessRunner[Process with Runner]
    
    ProcessRunner --> EvalFilter{Evaluate<br/>Filter}
    EvalFilter -->|Filtered Out| Ack1[Ack Message]
    EvalFilter -->|Pass| NextRunner{More<br/>Runners?}
    
    NextRunner -->|Yes| EvalIf
    NextRunner -->|No| CheckTarget
    
    CheckTarget -->|Yes| ConsumeTarget[Target Consumes Message]
    CheckTarget -->|No| ReplySource[Reply to Source]
    
    ConsumeTarget --> Ack2[Ack Message]
    ReplySource --> Done
    Ack1 --> Done
    Ack2 --> Done
    
    Done{More<br/>Messages?}
    Done -->|Yes| MsgBuffer
    Done -->|No| Shutdown[Graceful Shutdown]
    Shutdown --> CloseAll[Close All Connectors]
    CloseAll --> End([End])
    
  style Start fill:#90EE90,color:#111
  style End fill:#FFB6C1,color:#111
  style MsgBuffer fill:#87CEEB,color:#111
  style ProcessRunner fill:#FFD700,color:#111
  style ConsumeTarget fill:#FFA500,color:#111
  style ReplySource fill:#DDA0DD,color:#111
```

- **Source**: Produces messages from a data source (connector plugins)
- **Runner** (optional): Transforms, filters, or enriches messages (can chain multiple runners)
- **Target**: Consumes and publishes messages to a destination (connector plugins)

### Plugin-Based Architecture

Events Bridge uses a **dynamic plugin system** for connectors:

- **Connectors are compiled as Go plugins** (`.so` files) and loaded at runtime
- Each connector implements one or more interfaces: `Source`, `Runner`, or `Target`
- Plugins are discovered automatically from the `bin/connectors/` directory
- Configuration is passed to plugins via the `options` map in YAML
- This architecture allows:
  - **Easy extensibility**: Add new protocols without recompiling the main binary
  - **Hot-swappable connectors**: Update plugins independently
  - **Clean separation**: Each protocol/service lives in its own module

### gRPC Plugin Source Settlement

The gRPC plugin source streams messages with UUIDs and must reuse the same UUID when redelivering a logical message. The host settles each source message through a unary ACK or NAK RPC using that UUID, bounded by the configured plugin timeout. ACK includes the processed data and merged metadata only when `Source.Reply` is enabled. Plugin servers must make repeated identical dispositions idempotent and reject a conflicting disposition for the same UUID, returning RPC errors for failures.

This is a breaking protocol change: external plugin servers must implement the ACK/NAK handlers before deploying a host that uses them. If a final ACK fails, its outcome is uncertain; the host logs the error and does not send a follow-up NAK. Processing failures before final ACK continue to use NAK.

### gRPC Plugin Liveness

Managed gRPC plugins must report `STATUS_READY` before startup completes; the host retries status checks using the configured retry count and delay. After startup, the host checks status every `statusInterval` (3 seconds by default), which must be greater than zero. Each status RPC is bounded by the plugin `timeout` (5 seconds by default) and is canceled when the plugin is stopped.

Periodic RPC errors and any status other than `STATUS_READY` are logged, but do not stop or restart the plugin or the bridge. Monitoring continues at the next interval.

```mermaid
graph TB
    subgraph "Events Bridge Core"
        Main[Main Binary]
        Config[Configuration Loader]
        Bridge[Bridge Orchestrator]
        PluginLoader[Plugin Loader]
    end
    
    subgraph "Plugin System"
        SourceIface["Source Interface<br/>Produce() / Close()"]
        RunnerIface["Runner Interface<br/>Process() / Close()"]
        TargetIface["Destination Runner<br/>Process() / Close()"]
    end
    
    subgraph "Source Plugins"
        HTTP_S[HTTP.so]
        MQTT_S[MQTT.so]
        NATS_S[NATS.so]
        Kafka_S[Kafka.so]
        Others_S[...]
    end
    
    subgraph "Runner Plugins"
        WASM_R[WASM.so]
        ES5_R[ES5.so]
        Expr_R[Expr.so]
        GPT_R[GPT.so]
        Others_R[...]
    end
    
    subgraph "Target Plugins"
        HTTP_T[HTTP.so]
        MQTT_T[MQTT.so]
        Redis_T[Redis.so]
        PgSQL_T[PgSQL.so]
        Others_T[...]
    end
    
    Main --> Config
    Config --> Bridge
    Bridge --> PluginLoader
    
    PluginLoader -.->|loads| HTTP_S
    PluginLoader -.->|loads| MQTT_S
    PluginLoader -.->|loads| NATS_S
    PluginLoader -.->|loads| Kafka_S
    PluginLoader -.->|loads| Others_S
    
    PluginLoader -.->|loads| WASM_R
    PluginLoader -.->|loads| ES5_R
    PluginLoader -.->|loads| Expr_R
    PluginLoader -.->|loads| GPT_R
    PluginLoader -.->|loads| Others_R
    
    PluginLoader -.->|loads| HTTP_T
    PluginLoader -.->|loads| MQTT_T
    PluginLoader -.->|loads| Redis_T
    PluginLoader -.->|loads| PgSQL_T
    PluginLoader -.->|loads| Others_T
    
    HTTP_S -.->|implements| SourceIface
    MQTT_S -.->|implements| SourceIface
    NATS_S -.->|implements| SourceIface
    Kafka_S -.->|implements| SourceIface
    Others_S -.->|implements| SourceIface
    
    WASM_R -.->|implements| RunnerIface
    ES5_R -.->|implements| RunnerIface
    Expr_R -.->|implements| RunnerIface
    GPT_R -.->|implements| RunnerIface
    Others_R -.->|implements| RunnerIface
    
    HTTP_T -.->|implements| TargetIface
    MQTT_T -.->|implements| TargetIface
    Redis_T -.->|implements| TargetIface
    PgSQL_T -.->|implements| TargetIface
    Others_T -.->|implements| TargetIface
    
    Bridge --> SourceIface
    Bridge --> RunnerIface
    Bridge --> TargetIface
    
  style Main fill:#4A90E2,color:#fff
  style Bridge fill:#F5A623,color:#111
  style SourceIface fill:#7ED321,color:#111
  style RunnerIface fill:#BD10E0,color:#fff
  style TargetIface fill:#F8E71C,color:#111
```

**Plugin Interfaces:**

```go
// Source produces messages
type Source interface {
    Produce(buffer int) (<-chan *message.RunnerMessage, error)
    Close() error
}

// Runner transforms messages
type Runner interface {
    Process(context.Context, *message.RunnerInput) error
    Close() error
}

```

Sources produce messages; runners transform or publish them. `RunnerInput` exposes pipeline data and metadata but does not expose source ACK/NAK or the original source message. The bridge retains that message and owns its final disposition. A destination connector is configured as the final runner in the pipeline. Plugins export `NewSource` and/or `NewRunner` factory functions.

The `Runner.Process` signature is a breaking change for external runner plugins. Rebuild and update each runner plugin to accept `context.Context` and `*message.RunnerInput`; there is no compatibility adapter for the former `*message.RunnerMessage` signature. The bridge passes its run context to every runner. Use it for downstream operations and derive any connector-specific timeout from it. Some client APIs cannot cancel an operation once started, so cancellation may stop waiting promptly while the underlying operation continues until its own timeout.

### Source settlement capabilities

The optional `connectors.SettlementCapabilitiesProvider` reports separate `Ack`, `Nak`, and `Reply` booleans for a configured source. It does not change the `connectors.Source` interface. Startup warns when ACK/NAK is unsupported, when configured replies are unsupported, or when a source does not report its capabilities; these warnings do not prevent startup.

Capabilities describe only the source operation available to the bridge. They do not promise durable delivery, redelivery, exactly-once processing, or broker-level settlement. For example, MQTT ACK/NAK calls signal the local source handler but do not explicitly settle a broker message.

| Source or mode | ACK | NAK | Reply |
| --- | --- | --- | --- |
| HTTP, CoAP, gRPC | Yes | Yes | Yes |
| Google Pub/Sub | Yes | Yes | No |
| Kafka | Yes | No | No |
| MQTT | Yes | Yes | No |
| NATS JetStream (`subscribe` with `stream` and `consumer`) | Yes | Yes | No |
| CLI, Git, MongoDB, PostgreSQL, Redis Pub/Sub, Redis Streams | No | No | No |
| NATS Core request responder | Yes | Yes | Yes |
| NATS Core subscribe and KV-watch modes | No | No | No |
| Plugin source | Unknown; the remote plugin does not advertise capabilities | Unknown | Unknown |

NATS source `mode: request` is an inbound responder, not an outbound requester. It processes messages from the configured subject and sends the final runner output to the original NATS `Reply` subject only when `source.reply` is enabled. Processing failures return `{"error":"request processing failed"}` without internal details. Messages without a `Reply` subject are processed one-way. These are application-level responses; Core NATS does not provide broker ACK/NAK, durable settlement, or redelivery.

## Supported Connectors

### Sources & Targets

- **HTTP/HTTPS**: REST APIs and webhooks
- **MQTT**: IoT messaging protocol
- **NATS**: Cloud-native messaging system
- **Kafka**: Distributed event streaming
- **Redis**: Streams and Pub/Sub
- **PostgreSQL**: Database polling and LISTEN/NOTIFY
- **CoAP**: Constrained Application Protocol
- **Google Pub/Sub**: Cloud messaging
- **Git**: Repository monitoring
- **CLI**: Command-line input/output

### Runners

- **WASM**: WebAssembly modules for custom logic
- **ES5**: JavaScript transformation (Goja engine)
- **Expr**: Expression language for filtering and transformations
- **JSONLogic**: JSON-based logic rules
- **GPT**: OpenAI integration for AI-powered processing
- **Plugin**: Custom Go plugins

## Configuration

Events Bridge uses a simple YAML configuration that defines the pipeline:

### Basic Configuration Structure

```yaml
source:
  type: "http"           # Source connector type
  buffer: 100            # Message buffer size
  options:               # Source-specific options
    address: "0.0.0.0:8080"
    method: "POST"
    path: "/webhook"

runners:                 # Optional transformation pipeline
  - type: "jsonata"      # Transform the JSON payload
    routines: 10         # Concurrent processing goroutines
    options:
      expression: |
        {
          "temperatureF": $.temperature * 1.8 + 32,
          "sensor_id": $.id
        }
  
  - type: "mqtt"         # Publish the transformed message
    routines: 5
    options:
      address: "localhost:1883"
      topic: "events/processed"
      topicFromMetadataKey: "topic"
      qos: 1
```

`ifExpr` and `filterExpr` evaluate message metadata (for example, `metadata.path == "/webhook"`); they do not receive the JSON payload as `data`.

### Configuration via Environment Variables

**Option 1**: Specify config file path

```sh
export EB_CONFIG_FILE_PATH=/path/to/config.yaml
./events-bridge
```

**Option 2**: Provide configuration content directly

```sh
export EB_CONFIG_CONTENT="$(cat config.yaml)"
export EB_CONFIG_FORMAT=yaml  # or json
./events-bridge
```

Other configuration values can be overridden with the `EB_` prefix. Use double underscores to separate nested keys. Runner indexes are zero-based and must refer to an entry already present in `runners`; environment variables do not add or reorder runners:

```sh
export EB_RUNNERS__1__OPTIONS__SUBJECT=events.processed
```

This overrides `options.subject` on the second configured runner.

### Configuration Examples

Find complete configuration examples in the [`testers/config/`](testers/config/) directory:

- `http-wasm-http.yaml` - HTTP to HTTP with WASM transformation
- `nats-jlo-nats.yaml` - NATS to NATS with JSONLogic processing
- `kafka-jlo-kafka.yaml` - Kafka to Kafka with message filtering
- `mqtt-wasm-http.yaml` - MQTT to HTTP with WASM runner
- And many more...

## Installation

### Build from source

```sh
go build -o events-bridge ./src
```

### Build with Task (recommended)

```sh
task build
```

This creates the main binary and all connector plugins in `bin/`.

## Usage

### Running the Bridge

With a configuration file:

```sh
export EB_CONFIG_FILE_PATH=/path/to/config.yaml
./bin/events-bridge
```

Or run directly with Go:

```sh
export EB_CONFIG_FILE_PATH=/path/to/config.yaml
go run ./src/main.go
```

### Example: HTTP to MQTT with Transformation

```yaml
# config.yaml
source:
  type: "http"
  buffer: 100
  options:
    address: "0.0.0.0:8080"
    method: "POST"
    path: "/api/events"

runners:
  - type: "jsonata"
    routines: 10
    options:
      expression: |
        {
          "temperature": $.temp * 1.8 + 32,
          "sensor_id": $.id,
          "timestamp": $.timestamp
        }

  - type: "mqtt"
    routines: 5
    options:
      address: "localhost:1883"
      topic: "sensors/temperature"
      topicFromMetadataKey: "topic"
      qos: 1
```

### Graceful Shutdown

The bridge handles `SIGINT` and `SIGTERM` signals for graceful shutdown:

```sh
# Send SIGTERM
kill -TERM <pid>

# Or use Ctrl+C for SIGINT
```

All connectors are closed properly with retry logic to ensure clean resource cleanup.

## Security Features

Events Bridge includes multiple layers of security:

- **TLS/mTLS Support**: Encrypted connections for network protocols (HTTP, MQTT, NATS, Redis, PostgreSQL)
- **Authentication**: Token-based, certificate-based, and credential-based authentication
- **Input Validation**: Comprehensive sanitization and validation across all connectors
- **Secret Management**: Support for environment variables and external secret managers
- **Sandboxing**: Isolated execution environments for WASM and plugin-based code execution
- **Rate Limiting**: Protection against resource exhaustion and DoS attacks
- **Audit Logging**: Detailed logging of all operations for compliance and debugging

For detailed security information, see [`context/SECURITY-SUMMARY.md`](context/SECURITY-SUMMARY.md).

## Development

### Requirements

- Go 1.27.4+
- Docker (for integration tests)
- Task (optional, for build automation)
- golangci-lint (for linting)

### Available Tasks

```sh
task                    # Run all checks (fmt, lint, vet, test)
task build              # Build binaries and plugins
task test               # Run all tests
task test-coverage      # Generate coverage report
task security-scan      # Run security analysis
task lint               # Run golangci-lint
```

### Development Workflow

1. Make changes to code
2. Run tests: `go test ./...` or `task test`
3. Ensure 80%+ coverage: `task test-coverage`
4. Run linter: `golangci-lint run ./src/...`
5. Update inline documentation
6. Update `context/changes.md` with changes
7. Commit using conventional commits format

### Project Structure

```text
src/
  ├── main.go           # Application entry point
  ├── config/           # Configuration loading and validation
  ├── connectors/       # Plugin system and connector interfaces
  ├── message/          # Message types and utilities
  ├── common/           # Shared utilities (encoding, expressions, etc.)
  └── utils/            # Plugin loader and helpers

testers/                # Integration testing tools
localtest/              # Docker compose environments
```

## Testing

### Unit Tests

Run all unit tests:

```sh
go test ./...
```

Run tests with coverage:

```sh
go test -cover ./...
```

Generate HTML coverage report:

```sh
task test-coverage
# Opens coverage.html in browser
```

### Integration Tests

Integration tests use **Testcontainers** to spin up real dependencies (Kafka, Redis, PostgreSQL, NATS, MQTT, etc.) in Docker containers.

```sh
# Ensure Docker is running
docker ps

# Run integration tests
go test ./src/connectors/... -tags=integration
```

### Benchmark Tests

Benchmark tests are in separate `*_bench_test.go` files:

```sh
# Run all benchmarks
go test -bench=. ./...

# Run specific benchmark
go test -bench=BenchmarkMessageProcessing ./src/bridge
```

### Test Organization

```text
src/
├── bridge/
│   ├── bridge_test.go          # Unit tests
│   └── bridge_bench_test.go    # Benchmarks
├── connectors/
│   ├── http/
│   │   ├── http_test.go        # Unit tests
│   │   └── http_integration_test.go  # Integration tests
│   └── ...
└── testutil/                    # Shared test utilities
    ├── stub.go                  # Test stubs
    └── adapter.go               # Test adapters
```

## License

See the [LICENSE](LICENSE) file for details.
