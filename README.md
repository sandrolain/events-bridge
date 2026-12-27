<picture>
  <source media="(prefers-color-scheme: dark)" srcset="dashboard-ui/src/assets/logo-dark.svg">
  <img src="dashboard-ui/src/assets/logo-light.svg" alt="" width="96">
</picture>

# Events Bridge

A flexible, plugin-based event streaming platform for integrating and transforming messages across different protocols and data sources.

## Overview

Events Bridge enables you to:

- **Consume** events from a source (HTTP, MQTT, NATS, Kafka, Redis, PostgreSQL, CoAP, Git, etc.)
- **Transform** messages through one or more runners (WASM, ES5, Expr, JSONLogic, GPT, ACP)
- **Publish** events to a target using the same variety of protocols
- **Run** multiple named, supervised pipelines in one process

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

## Documentation

| Page | Content |
|---|---|
| [Architecture](docs/architecture.md) | Pipeline model, plugins, settlement, delivery guarantees, telemetry |
| [Configuration](docs/configuration.md) | File structure, pipeline options, environment overrides, validation |
| [Connectors](docs/connectors/README.md) | One page per source, runner and service |
| [Operations](docs/operations.md) | Services, limits, running, security, several bridges |
| [Development](docs/development.md) | Tasks, project layout, tests |
| [Docker](docker/README.md) | Images and containers |
| [Examples](examples/) | Runnable configurations |
| [Brand](docs/brand.md) | Logo, colour tokens and themes |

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

## License

See the [LICENSE](LICENSE) file for details.
