<picture>
  <source media="(prefers-color-scheme: dark)" srcset="dashboard-ui/src/assets/logo-dark.svg">
  <img src="dashboard-ui/src/assets/logo-light.svg" alt="" width="96">
</picture>

# Events Bridge

A flexible, plugin-based event streaming platform for integrating and transforming messages across different protocols and data sources.

## Overview

Events Bridge enables you to:

- **Consume** events from a source (HTTP, MQTT, NATS, Kafka, Redis, PostgreSQL, CoAP, Git, etc.)
- **Transform** messages through one or more runners (WASM, ES5, JSONata, GPT, ACP)
- **Deploy** your own functions, in any language, with `git push` ([function runner](docs/connectors/function.md))
- **Publish** events to a target using the same variety of protocols
- **Run** multiple named, supervised pipelines in one process

All through a simple YAML configuration file.

## Quick Start

Requires Go 1.27.5 or later, Node.js 26 with npm, a C compiler and [Task](https://taskfile.dev).

```sh
# 1. Build the dashboard, the executable and the connector plugins
task build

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

# 4. From another terminal, send a test message.
#    The runner forwards it to http://localhost:9090/receive, so start a receiver
#    there first: without one, the request fails with status 500.
curl -X POST http://localhost:8080/webhook \
  -H "Content-Type: application/json" \
  -d '{"message": "Hello Events Bridge!"}'
```

### Run the image instead of building

The container image has the bridge and every connector plugin. To run it instead of steps 1 and 3, save the configuration from step 2 as `config.yaml` and run:

```sh
docker run --rm -p 8080:8080 \
  -v "$PWD:/app/config:ro" \
  -e EB_CONFIG_FILE_PATH=/app/config/config.yaml \
  ghcr.io/sandrolain/events-bridge:1
```

Inside the container, `localhost` is the container itself. On Docker Desktop, use `http://host.docker.internal:9090/receive` as the runner `url`. More in [Docker](docker/README.md).

## Documentation

| Page | Content |
|---|---|
| [Architecture](docs/architecture.md) | Pipeline model, plugins, settlement, delivery guarantees, telemetry |
| [Configuration](docs/configuration.md) | File structure, pipeline options, environment overrides, validation |
| [Connectors](docs/connectors/README.md) | One page per source, runner and service |
| [Metadata keys](docs/metadata.md) | Keys written by the bridge and by each connector |
| [Operations](docs/operations.md) | Services, limits, running, security, several bridges |
| [Compatibility](docs/compatibility.md) | What stays stable in 1.x, supported versions |
| [Upgrade to v1](docs/upgrade-to-v1.md) | Changes from `v0.1` |
| [Security policy](SECURITY.md) | Reporting a vulnerability |
| [Development](docs/development.md) | Tasks, project layout, tests |
| [Releasing](docs/releasing.md) | Maintainers: tags, release candidates, publishing the image |
| [Docker](docker/README.md) | Images and containers |
| [Examples](examples/) | Runnable configurations |
| [Brand](docs/brand.md) | Logo, colour tokens and themes |

## Installation

### Build with Task (recommended)

```sh
task build
```

This creates the main binary and all connector plugins in `bin/`.

### Build without Task

The executable embeds the dashboard and loads connectors from a `connectors/` directory next to it, so build the assets first and at least the plugins your configuration uses:

```sh
(cd dashboard-ui && npm ci && npm run build)
go build -o bin/events-bridge ./src
go build -buildmode=plugin -o bin/connectors/http.so ./src/connectors/http
```

## License

See the [LICENSE](LICENSE) file for details.
