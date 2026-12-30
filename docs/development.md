# Development and testing

Building, developing and testing Events Bridge. To publish a version, see [Releasing](releasing.md).

## Development

### Requirements

- Go 1.27.5+ and a C compiler (connector plugins need CGO)
- Node.js 26 with npm (for the embedded dashboard)
- Task (build automation)
- Docker (for integration tests)
- golangci-lint (for linting)

### Available Tasks

```sh
task                    # Format, lint and test
task build              # Build the dashboard, the executable and the plugins
task test               # Run all tests and generate the coverage report
task lint               # Run golangci-lint and the dashboard linter
task trivy              # Scan dependencies, secrets and configuration
task check              # Run the full delivery gate
```

### Development Workflow

1. Make changes to code
2. Run tests: `go test ./src/<package>` while working, then `task test`
3. Ensure 80%+ coverage: `task test` prints the total
4. Run linter: `task lint`
5. Update inline documentation
6. Add user-visible changes to [`CHANGELOG.md`](../CHANGELOG.md)
7. Commit using conventional commits format

### Project Structure

```text
src/
  ├── main.go           # Application entry point
  ├── config/           # Configuration loading and validation
  ├── connectors/       # Plugin system and connector interfaces
  ├── functionmanager/  # Builds, runs and replaces function containers
  ├── message/          # Message types and utilities
  ├── common/           # Shared utilities (encoding, expressions, etc.)
  └── utils/            # Plugin loader and helpers

sdk/                    # Public packages; never import src/
  ├── cli/              # Programs for the cli connector
  ├── evbf/             # EVBF binary message format
  └── plugin/           # External gRPC plugins and their protocol

testers/                # Integration testing tools
localtest/              # Docker compose environments
```

## Testing

After `task build`, validate all bridge configuration YAML files under `examples/` with `go test -count=1 -v ./testers/config`.

### HTTP and NATS pipeline E2E

Run `task test-e2e-events` to build the bridge with its HTTP, JSONata, and NATS plugins and exercise them through real local protocol clients. The suite uses a loopback HTTP receiver and an embedded NATS server. It covers HTTP transformation, filtering, malformed JSON, binary payloads, and replies. The NATS cases cover Core requests and one-way messages, disabled success replies, and JetStream ACK timing and redelivery after a rejected publication.

The task requires the project Go toolchain and a host that supports Go plugins. It uses no Docker daemon. Failed cases print the bridge log. Run it separately from the package tests and the workspace Compose suite.

### PostgreSQL pipeline E2E

Run `task test-e2e-postgresql` to exercise HTTP → JSONata → PostgreSQL with the real bridge and connector plugins. The suite starts an isolated PostgreSQL 17 container, sends two events with the same key, checks the transformed upsert and row count through SQL, then confirms malformed JSON leaves the row unchanged. It requires a Docker-compatible daemon and uses only its private table and container.

### Kafka pipeline E2E

Run `task test-e2e-kafka` to exercise Kafka → Kafka with the real bridge and connector plugins. The success case verifies the exact binary payload and key on a separate output topic, then checks the input consumer group's committed offset through the broker. The failure case sends malformed JSON, verifies the output topic stays empty and reads the group's offset without claiming redelivery. It starts an isolated Kafka container and requires a Docker-compatible daemon.

These service-specific tasks remain separate from `task test`, `task test-integration`, and `task test-e2e-events`; CI runs the Kafka and PostgreSQL suites in their own matrix jobs. They are not project-wide delivery gates.

CI runs the event and MCP suites in the pipeline E2E job, the Kafka and PostgreSQL cases in separate service E2E matrix jobs, the connector integration suites in the Integration job, and the workspace suite in its own job. All remain outside `task test` and `task check`.

### Workspace Docker Compose E2E

The opt-in workspace E2E suite builds Events Bridge and its Git, Docker, and HTTP plugins, starts a dedicated Gitea server and HTTP capture receiver, and runs the real HTTP source through the pipeline. It covers Git imports from payload and metadata, payload precedence over legacy metadata, repository allowlisting, multipart workspaces, executable replacement, handled and unhandled Docker errors, timeout, and an HTTP publication completed before a later runner fails.

Prerequisites: Go 1.27.5+, Task, Docker CLI with the Compose plugin, and a running Docker-compatible daemon. The daemon must be able to bind-mount paths under this repository into runner containers (Docker Desktop or Colima on macOS, Docker Engine on Linux). The suite requires the pinned images `gitea/gitea:1.24.6` and `alpine:3.24.4`; pull them before running:

```sh
docker pull gitea/gitea:1.24.6
docker pull alpine:3.24.4
task test-e2e-workspace
```

CI runs the suite in its own Linux job after pulling the two images and archives `context/tmp/workspace-e2e-*` on failure. Keep it separate from `task test` and `task test-integration`; it is not an obligatory project gate. Once the scenario matrix starts, the run writes `results.json`, bridge logs, Compose logs, generated configuration, fixtures, and workspace diagnostics under its unique evidence directory. `results.json` records per-scenario source status, captured bytes, workspace cleanup, Docker container identifiers, and assertion errors. The test removes its own Compose project, volume, network, and runner containers on normal completion and test failure.

If the test process is interrupted before its cleanup runs, use the project name and evidence directory printed at startup to remove only that run's Compose resources:

```sh
RUN_DIR=context/tmp/workspace-e2e-<run-id>
set -a
. "$RUN_DIR/compose.env"
set +a
docker compose --project-name "$COMPOSE_PROJECT_NAME" --env-file "$RUN_DIR/compose.env" \
  --file localtest/workspace-e2e/compose.yaml down --volumes --remove-orphans
```

The runner's bind mount must also be visible to the active daemon. Remote Docker daemons without access to the repository path are unsupported.

### Unit Tests

Run all unit tests:

```sh
# Generate the embedded dashboard assets before direct Go commands.
task dashboard-build
go test ./...
```

Run tests with coverage:

```sh
task dashboard-build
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

# Exercise ACP stdio, the container-to-host MCP route, file policy, patch
# integrity, and container cleanup without calling a model provider
EVENTS_BRIDGE_DOCKER_E2E=1 go test -tags=integration -run TestACPContainerMCPWorkspaceEndToEnd -v ./src/connectors/acp
```

The ACP end-to-end test builds a deterministic fixture agent in a minimal scratch image. It uses the active Docker CLI context by default; set `EVENTS_BRIDGE_DOCKER_CONTEXT` to select one explicitly. The test requires a running Docker-compatible engine and does not use Copilot credentials or make model requests.

The function manager tests use the Docker CLI and the active engine:

```sh
go test -tags=integration -run Integration ./src/functionmanager
```

`TestIntegrationStartVersion` is skipped on this path: it connects to sockets in a volume, so it needs `FUNCTION_TEST_VOLUME` and `FUNCTION_TEST_SOCKET_DIR` and a test process in a container that mounts that volume.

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
