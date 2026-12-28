# Docker & Kubernetes Deployment

This directory contains all necessary files to deploy events-bridge using Docker and Kubernetes.

## Directory Structure

```
docker/
├── Dockerfile                 # Multi-stage Docker build (Alpine)
├── build.sh                   # Build wrapper: connector subset, Docker CLI, platform, tag
├── docker-compose.yaml        # Docker Compose example with dependencies
├── kubernetes-manifest.yaml   # Complete Kubernetes deployment
├── config/
│   └── config.yaml           # Example configuration file
└── README.md                 # This file
```

## Docker Build

### Build Image Details

The image uses Alpine Linux (musl libc) for both the builder and the runtime:

- **Builder**: `golang:1.27.5-alpine` with `gcc` and `musl-dev`. CGO is enabled
  for the executable and for every connector plugin, so they share one toolchain
  and one libc.
- **Dashboard assets**: built on `$BUILDPLATFORM`, since the output is
  architecture independent.
- **Runtime**: `alpine:3.25.1` with `ca-certificates` and `tzdata`, the
  Docker CLI (optional), and no other packages. With `WITH_GO_TOOLCHAIN=true`
  the runtime is `golang:1.27.5-alpine3.25` instead.
- **Go plugins**: every connector under `src/connectors/` is built with
  `-buildmode=plugin -trimpath -ldflags="-s -w"`, the same flags as the executable.
  An unknown connector name fails the build.
- **Target architecture**: `linux/amd64` by default. The build runs under emulation
  when the Docker host is arm64 (for example Colima with Rosetta), so it is slower
  than a native build.

The executable and plugins are placed in `/app` and `/app/connectors/`.
The runtime user is UID/GID 1000. `/app/config` and `/app/data` are owned by
that user; the executable and plugins are root-owned and not writable by others,
as required by the plugin loader.

The Docker connector and the ACP connector need the Docker CLI and access to a
Docker daemon. Set `WITH_DOCKER_CLI=false` to leave the CLI out.

### Build locally

```bash
# Using task command
task docker-build

# Or with custom image name and tag
IMAGE_NAME=myregistry/events-bridge IMAGE_TAG=v1.0.0 task docker-build

# Using the build script (linux/amd64, all connectors)
docker/build.sh --tag events-bridge:latest

# Using docker directly
docker build --platform linux/amd64 -f docker/Dockerfile -t events-bridge:latest .
```

### Build a subset of connectors

`docker/build.sh` passes the build arguments to `docker build` and does not parse
any configuration:

```bash
# Only the HTTP, NATS, and JSONata connectors
docker/build.sh --connectors http,nats,jsonata --tag events-bridge:subset

# Without the Docker CLI, for a smaller image
docker/build.sh --with-docker-cli false

# With the Go toolchain, for the function runner
docker/build.sh --with-go-toolchain true --tag events-bridge:latest-go

# Show all options
docker/build.sh --help
```

Build arguments:

| Argument | Default | Meaning |
|---|---|---|
| `CONNECTORS` | empty (all connectors) | Comma-separated plugin names. Unknown names fail the build. |
| `WITH_DOCKER_CLI` | `true` | Copy the Docker CLI into the runtime image. |
| `WITH_GO_TOOLCHAIN` | `false` | Use the Go image as runtime base, so the `function` runner can build Go functions. |
| `GOFLAGS` | empty | Optional Go build flags, for example `-p=1` on small machines. |
| `GOMAXPROCS` | empty | Optional Go scheduler limit for the build. |
| `GOGC` | empty | Optional Go garbage collector target for the build. |
| `GOMEMLIMIT` | empty | Optional soft memory limit for the build, for example `768MiB`. |

The memory settings are off by default. Set them only on small build machines:

```bash
docker/build.sh --build-arg GOFLAGS=-p=1 --build-arg GOMAXPROCS=1 \
  --build-arg GOGC=30 --build-arg GOMEMLIMIT=768MiB
```

### Runtime function builds

The Go variant compiles functions with `GOTOOLCHAIN=local`, so the image Go
version must not be older than the one in a function's `go.mod`. It has no `git`:
module downloads that need it (direct fetches, bypassing the module proxy) fail.
Keep `repositoryPath`, `releasePath` and the dashboard database under `/app/data`,
and mount a volume there to keep them across container replacements.
A function that imports `sdk/evbf` must require `github.com/sandrolain/events-bridge`
in its `go.mod` and commit the matching `go.sum`.

### Build multi-architecture image

```bash
# Build for linux/amd64 and linux/arm64
task docker-build-multiarch

# With custom registry
REGISTRY=myregistry.io IMAGE_NAME=events-bridge IMAGE_TAG=v1.0.0 task docker-build-multiarch
```

## Docker Run

### Run with mounted configuration

```bash
# Using task command
task docker-run

# Using docker directly
docker run --rm -it \
  -v $(pwd)/docker/config:/app/config:ro \
  -p 8080:8080 \
  events-bridge:latest
```

Validate a configuration without starting the bridge:

```bash
docker run --rm \
  -v $(pwd)/docker/config:/app/config:ro \
  -e EB_CONFIG_FILE_PATH=/app/config/config.yaml \
  events-bridge:latest /app/events-bridge --validate
```

### Run with custom config path

```bash
docker run --rm -it \
  -v /path/to/your/config:/app/config:ro \
  -e CONFIG_PATH=/app/config/config.yaml \
  -p 8080:8080 \
  events-bridge:latest
```

## Docker Compose

### Start all services

```bash
# Using task command
task docker-compose-up

# Using docker-compose directly
cd docker
docker-compose up -d
```

The docker-compose setup includes:

- events-bridge (main application)
- NATS server (for testing)
- Redis (for testing)
- PostgreSQL (for testing)

### View logs

```bash
# Using task command
task docker-compose-logs

# Using docker-compose directly
cd docker
docker-compose logs -f events-bridge
```

### Stop all services

```bash
# Using task command
task docker-compose-down

# Using docker-compose directly
cd docker
docker-compose down
```

## Kubernetes Deployment

### Prerequisites

- Kubernetes cluster (minikube, kind, or cloud provider)
- kubectl configured
- Docker image pushed to a registry accessible by your cluster

### Deploy to Kubernetes

```bash
# Using task command
task k8s-deploy

# Using kubectl directly
kubectl apply -f docker/kubernetes-manifest.yaml
```

This will create:

- Namespace: `events-bridge`
- ConfigMap: `events-bridge-config`
- ServiceAccount: `events-bridge`
- Deployment: 2 replicas with resource limits
- Service: ClusterIP on port 8080
- HorizontalPodAutoscaler: 2-10 replicas based on CPU/memory
- PodDisruptionBudget: Minimum 1 replica available

### Check status

```bash
# Using task command
task k8s-status

# Using kubectl directly
kubectl -n events-bridge get all
kubectl -n events-bridge get configmap
```

### View logs

```bash
# Using task command
task k8s-logs

# Using kubectl directly
kubectl -n events-bridge logs -f -l app=events-bridge
```

### Update configuration

Edit the ConfigMap and restart pods:

```bash
# Edit the ConfigMap
kubectl -n events-bridge edit configmap events-bridge-config

# Restart deployment to pick up changes
kubectl -n events-bridge rollout restart deployment events-bridge

# Watch rollout status
kubectl -n events-bridge rollout status deployment events-bridge
```

### Delete deployment

```bash
# Using task command
task k8s-delete

# Using kubectl directly
kubectl delete -f docker/kubernetes-manifest.yaml
```

## Configuration

The configuration file should be mounted at `/app/config/config.yaml`.

### Environment Variables

- `EB_CONFIG_FILE_PATH`: Path to configuration file.
- `CONFIG_PATH`: Fallback path for existing deployments (default: `/app/config/config.yaml`).
  Only the default container command reads it; set `EB_CONFIG_FILE_PATH` when you override the command.
- `LOG_LEVEL`: `debug`, `info` (default), `warn` or `error`. Other values stop startup.

### Example Configuration

See `config/config.yaml` for a complete example. To check it, see
[Run with mounted configuration](#run-with-mounted-configuration).

```yaml
source:
  type: http
  buffer: 100
  options:
    address: ":8080"
    path: "/webhook"

runners:
  - type: http
    routines: 4
    options:
      url: "http://target-service:8080/events"
      method: POST
      timeout: 30s
```

## Security

The Docker image:

- Runs as non-root user (UID 1000)
- Uses a multi-stage build; the runtime is Alpine with only ca-certificates and tzdata
- Builds only the connector plugins you select
- Health check: `pidof events-bridge` (process running)

The Kubernetes deployment:

- Enforces security contexts
- Drops all capabilities
- Runs as non-root
- Uses read-only root filesystem where possible
- Includes pod anti-affinity for better distribution
- Has resource limits and requests
- Includes liveness and readiness probes

## Monitoring

### Health Checks

The image checks that the `events-bridge` process is running (`pidof`). The
Compose and Kubernetes manifests use the same check:

```bash
# Docker
docker ps

# Kubernetes
kubectl -n events-bridge get pods
```

### Metrics and Logs

View application logs:

```bash
# Docker
docker logs -f <container-id>

# Docker Compose
docker-compose logs -f events-bridge

# Kubernetes
kubectl -n events-bridge logs -f -l app=events-bridge
```

## Troubleshooting

### Container won't start

1. Check logs: `docker logs <container-id>`
2. Verify configuration file exists and is valid
3. Check port conflicts

### Kubernetes pod in CrashLoopBackOff

1. Check logs: `kubectl -n events-bridge logs <pod-name>`
2. Verify ConfigMap exists: `kubectl -n events-bridge get configmap`
3. Check resource limits
4. Verify image pull policy and registry access

### Configuration not updating

1. Restart deployment after ConfigMap changes
2. Verify volume mounts
3. Check file permissions

## Production Considerations

1. **Image Registry**: Push images to a private registry
2. **Secrets**: Use Kubernetes Secrets for sensitive data
3. **Monitoring**: Add Prometheus metrics and alerts
4. **Logging**: Configure structured logging and aggregation
5. **Backups**: Regular backups of configuration
6. **Scaling**: Adjust HPA settings based on load
7. **Network Policies**: Implement network segmentation
8. **Resource Limits**: Tune based on actual usage
9. **TLS**: Enable TLS for all network communications
10. **RBAC**: Implement proper role-based access control

## Available Task Commands

```bash
# Docker
task docker-build              # Build Docker image
task docker-build-multiarch    # Build multi-arch image
task docker-run               # Run locally
task docker-push              # Push to registry

# Docker Compose
task docker-compose-up        # Start services
task docker-compose-down      # Stop services
task docker-compose-logs      # View logs

# Kubernetes
task k8s-deploy              # Deploy to k8s
task k8s-delete              # Delete resources
task k8s-logs                # View logs
task k8s-status              # Check status
```
