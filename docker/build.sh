#!/usr/bin/env bash
# Build the events-bridge image with a selected set of connector plugins.
# Thin wrapper over `docker build`; see `docker/build.sh --help`.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/.." && pwd)"

usage() {
  cat <<'EOF'
Usage: docker/build.sh [options]

Options:
  --connectors LIST       Comma-separated connector plugins to build (for example
                          "http,nats,jsonata"). Default: all connectors.
                          Unknown names fail the build.
  --with-docker-cli BOOL  Include the Docker CLI for the docker and ACP connectors
                          (true or false). Default: true.
  --with-go-toolchain BOOL
                          Run on the Go image so the function runner can build Go
                          functions (true or false). Default: false.
  --platform PLATFORM     Target platform. Default: linux/amd64.
  --tag TAG               Image tag. Default: events-bridge:latest.
  --build-arg KEY=VALUE   Extra build argument, may be repeated. Use it for the
                          optional memory settings: GOFLAGS, GOMAXPROCS, GOGC, GOMEMLIMIT.
  -h, --help              Show this help and exit.

Examples:
  docker/build.sh
  docker/build.sh --connectors http,nats,jsonata --tag events-bridge:subset
  docker/build.sh --with-docker-cli false --platform linux/amd64
  docker/build.sh --build-arg GOFLAGS=-p=1 --build-arg GOMAXPROCS=1 \
                  --build-arg GOGC=30 --build-arg GOMEMLIMIT=768MiB
EOF
}

connectors=""
with_docker_cli="true"
with_go_toolchain="false"
platform="linux/amd64"
tag="events-bridge:latest"
build_args=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --connectors)
      [[ $# -ge 2 ]] || { echo "error: --connectors requires a value" >&2; exit 2; }
      connectors="$2"
      shift 2
      ;;
    --with-docker-cli)
      [[ $# -ge 2 ]] || { echo "error: --with-docker-cli requires true or false" >&2; exit 2; }
      case "$2" in
        true|false) with_docker_cli="$2" ;;
        *) echo "error: --with-docker-cli must be true or false" >&2; exit 2 ;;
      esac
      shift 2
      ;;
    --with-go-toolchain)
      [[ $# -ge 2 ]] || { echo "error: --with-go-toolchain requires true or false" >&2; exit 2; }
      case "$2" in
        true|false) with_go_toolchain="$2" ;;
        *) echo "error: --with-go-toolchain must be true or false" >&2; exit 2 ;;
      esac
      shift 2
      ;;
    --platform)
      [[ $# -ge 2 ]] || { echo "error: --platform requires a value" >&2; exit 2; }
      platform="$2"
      shift 2
      ;;
    --tag)
      [[ $# -ge 2 ]] || { echo "error: --tag requires a value" >&2; exit 2; }
      tag="$2"
      shift 2
      ;;
    --build-arg)
      [[ $# -ge 2 ]] || { echo "error: --build-arg requires KEY=VALUE" >&2; exit 2; }
      build_args+=(--build-arg "$2")
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "error: unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if ! command -v docker >/dev/null 2>&1; then
  echo "error: docker is not installed or not in PATH" >&2
  exit 1
fi

echo "Building ${tag} for ${platform}"
echo "  connectors:      ${connectors:-<all>}"
echo "  docker cli:      ${with_docker_cli}"

docker build \
  --platform "${platform}" \
  --file "${repo_root}/docker/Dockerfile" \
  --tag "${tag}" \
  --build-arg "CONNECTORS=${connectors}" \
  --build-arg "WITH_DOCKER_CLI=${with_docker_cli}" \
  --build-arg "WITH_GO_TOOLCHAIN=${with_go_toolchain}" \
  ${build_args[@]+"${build_args[@]}"} \
  "${repo_root}"
