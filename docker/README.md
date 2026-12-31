# Docker & Kubernetes Deployment

This directory contains all necessary files to deploy events-bridge using Docker and Kubernetes.

## Directory Structure

```
docker/
├── Dockerfile                 # Multi-stage Docker build (Alpine)
├── build.sh                   # Build wrapper: connector subset, platform, tag, OCI archive
├── check-image.sh             # Checks an image against the expected version and commit
├── entrypoint.sh              # Entry point of the image
├── THIRD_PARTY_NOTICES.txt    # Licences of the programs the image adds
├── notices/                   # Generates the licence notices of the Go modules
├── docker-compose.yaml        # Docker Compose example with dependencies
├── kubernetes-manifest.yaml   # Complete Kubernetes deployment
├── config/
│   └── config.yaml           # Example configuration file
└── README.md                 # This file
```

## Docker Build

### Image content

There is one image, without variants. It serves the bridge, the built-in
function manager and the separate `function-manager`. It contains no language
runtime, Go toolchain, `git` or Docker Compose.

- **Builder**: `golang:1.27.5-alpine` with `gcc` and `musl-dev`. CGO is enabled
  for the executable and for every connector plugin, so they share one toolchain
  and one libc.
- **Dashboard assets**: built on `$BUILDPLATFORM`, since the output is
  architecture independent.
- **Runtime**: `alpine:3.25.1` with `ca-certificates`, `tzdata`, the Docker CLI
  from `docker:29.10.2-cli` and the `buildx` plugin.
- **buildx**: 0.39.1, built from its tagged source with a newer Go and two newer
  modules, because the published program has known vulnerabilities that they fix.
- **Go plugins**: every connector under `src/connectors/` is built with
  `-buildmode=plugin -trimpath -ldflags="-s -w"`, the same flags as the executable.
  An unknown connector name fails the build.
- **Target architecture**: `linux/amd64` by default. The build runs under emulation
  when the Docker host is arm64 (for example Colima with Rosetta), so it is slower
  than a native build.

The executable and plugins are in `/app` and `/app/connectors/`. The licence notices
are in `/app/THIRD_PARTY_NOTICES.txt`, and in `/app/THIRD_PARTY_NOTICES-*.txt` for the
Go modules, the npm packages of the dashboard, and the modules of buildx and the
Docker CLI. The last four are generated during the image build from the sources, so
they follow the build. The runtime user is `events`, UID/GID
1000, with home `/home/events`. It owns `/app/config`, `/app/data` and
`/run/events-bridge/functions` (mode `0700`); a new named volume mounted there
copies this owner and mode. The executable and plugins are root-owned and not
writable by others, as required by the plugin loader.

The `function` runner, the Docker connector and the ACP connector use the Docker
CLI and need access to a Docker daemon. Engine access is close to root access on
the host.

### Entry point

`/app/entrypoint.sh` runs `events-bridge` when the command is empty, starts with
`-`, or is `function-manager`. In these cases, when neither `EB_CONFIG_CONTENT`
nor `EB_CONFIG_FILE_PATH` is set, it reads the file named by `CONFIG_PATH`. Any
other command runs as given, with the environment unchanged.

### Use the published image

The published image has every connector plugin, so you can pull it instead of building it:

```bash
docker pull ghcr.io/sandrolain/events-bridge:1
```

The tag `1` follows the latest 1.x release. Use a version tag such as `ghcr.io/sandrolain/events-bridge:1.2.3` to pin a version. The examples in the Docker Run section use `ghcr.io/sandrolain/events-bridge:1`. After a local build, use the tag you gave it, for example `events-bridge:latest`.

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

# Show all options
docker/build.sh --help
```

`docker/build.sh` and `task docker-build` set `VERSION` and `COMMIT` from Git. Set the
`VERSION` environment variable to choose another version. A direct `docker build` needs
them as build arguments, because the build context does not contain the Git data.

Build arguments:

| Argument | Default | Meaning |
|---|---|---|
| `CONNECTORS` | empty (all connectors) | Comma-separated plugin names. Unknown names fail the build. |
| `VERSION` | empty (`dev`) | Version reported by `--version` and by the image label `org.opencontainers.image.version`. |
| `COMMIT` | empty (`unknown`) | Commit reported by `--version` and by the image label `org.opencontainers.image.revision`. |
| `GOFLAGS` | empty | Optional Go build flags, for example `-p=1` on small machines. |
| `GOMAXPROCS` | empty | Optional Go scheduler limit for the build. |
| `GOGC` | empty | Optional Go garbage collector target for the build. |
| `GOMEMLIMIT` | empty | Optional soft memory limit for the build, for example `768MiB`. |

The memory settings are off by default. Set them only on small build machines:

```bash
docker/build.sh --build-arg GOFLAGS=-p=1 --build-arg GOMAXPROCS=1 \
  --build-arg GOGC=30 --build-arg GOMEMLIMIT=768MiB
```

### Write an OCI archive

`--oci FILE` also exports the same build to `FILE` as an OCI archive, with
provenance and SBOM attestations. The script then checks that the archive holds
the image loaded under `--tag`. The release workflow publishes these archives.

```bash
docker/build.sh --platform linux/arm64 --oci events-bridge-linux-arm64.oci.tar
```

The option needs `jq`, `tar` and a `docker-container` buildx builder. Create one
with `docker buildx create --name events-bridge --driver docker-container --use`,
or set `BUILDX_BUILDER` to another builder.

### Check an image

`docker/check-image.sh` checks a built image: the sample configuration, the
version and commit labels, the Docker CLI and `buildx` in the image, the function
manager directory and the third-party notices. It does not scan for
vulnerabilities. It exits with status 1 when a check fails:

```bash
docker/check-image.sh --image events-bridge:latest --version v1.0.0 \
  --commit "$(git rev-parse HEAD)"
```

- `--image` is the image reference to check.
- `--version` is the version that the label `org.opencontainers.image.version`
  and `--version` of the executable must report, for example `v1.0.0`.
- `--commit` is optional. If it is given, the label
  `org.opencontainers.image.revision` must hold it.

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
  ghcr.io/sandrolain/events-bridge:1
```

Validate a configuration without starting the bridge:

```bash
docker run --rm \
  -v $(pwd)/docker/config:/app/config:ro \
  -e EB_CONFIG_FILE_PATH=/app/config/config.yaml \
  ghcr.io/sandrolain/events-bridge:1 /app/events-bridge --validate
```

To mount a single file, use `--mount type=bind,src=/path/to/config.yaml,dst=/app/config/config.yaml,readonly`. With `-v`, Docker creates an empty directory when the file does not exist.

### Run with custom config path

```bash
docker run --rm -it \
  -v /path/to/your/config:/app/config:ro \
  -e CONFIG_PATH=/app/config/config.yaml \
  -p 8080:8080 \
  ghcr.io/sandrolain/events-bridge:1
```

### Run the function manager separately

By default the bridge manages its functions itself and needs the engine socket.
To keep the socket out of the bridge, run the manager in a second container with
the same image and configuration:

- the manager runs the command `function-manager` and has the engine socket;
- the bridge has `EB_FUNCTION_MANAGER=external` and mounts the socket volume
  read-only;
- both mount the same volume at `/run/events-bridge/functions`. Its name must
  match the `socketVolume` option (default `events-bridge-functions`).

The socket belongs to a group of the engine host, so add that group to the
container that uses it:

```bash
gid=$(docker run --rm -v /var/run/docker.sock:/var/run/docker.sock \
  ghcr.io/sandrolain/events-bridge:1 stat -c %g /var/run/docker.sock)

docker run -d --name function-manager --restart unless-stopped \
  --group-add "$gid" \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v events-bridge-functions:/run/events-bridge/functions \
  -v /path/to/your/config:/app/config:ro \
  ghcr.io/sandrolain/events-bridge:1 function-manager

docker run -d --name events-bridge --restart unless-stopped \
  -e EB_FUNCTION_MANAGER=external \
  -v events-bridge-functions:/run/events-bridge/functions:ro \
  -v /path/to/your/config:/app/config:ro \
  -p 8080:8080 \
  ghcr.io/sandrolain/events-bridge:1
```

In Compose, set `command: function-manager` on the manager service, and give the
volume an explicit `name:`, so that Compose does not add the project name to it.

With a read-only root filesystem, a container that builds functions also needs
`--tmpfs /tmp -e DOCKER_CONFIG=/tmp/docker`, because the Docker CLI and `buildx`
write their state to the home directory by default. `BUILDX_CONFIG` alone is not
enough: pulling a base image that the engine does not have writes to
`DOCKER_CONFIG` too.

[examples/http-function](../examples/http-function/README.md) has complete
Compose files for both forms.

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
- The image, `ghcr.io/sandrolain/events-bridge:1`, pulled by your cluster. For a local image, push it to a registry that your cluster can reach and change `image` in the manifest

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
  Only the entry point reads it, for `events-bridge` itself (see [Entry point](#entry-point));
  set `EB_CONFIG_FILE_PATH` when you run `/app/events-bridge` as the command.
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
- Uses a multi-stage build; the runtime is Alpine with ca-certificates, tzdata,
  the Docker CLI and buildx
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
