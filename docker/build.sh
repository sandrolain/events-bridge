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
  --platform PLATFORM     Target platform. Default: linux/amd64.
  --tag TAG               Image tag. Default: events-bridge:latest.
  --build-arg KEY=VALUE   Extra build argument, may be repeated. Use it for the
                          optional memory settings: GOFLAGS, GOMAXPROCS, GOGC, GOMEMLIMIT.

Environment:
  VERSION                 Version reported by --version and by the image label.
                          Default: "git describe" of the repository.
  -h, --help              Show this help and exit.

Examples:
  docker/build.sh
  docker/build.sh --connectors http,nats,jsonata --tag events-bridge:subset
  docker/build.sh --platform linux/arm64
  docker/build.sh --build-arg GOFLAGS=-p=1 --build-arg GOMAXPROCS=1 \
                  --build-arg GOGC=30 --build-arg GOMEMLIMIT=768MiB
EOF
}

connectors=""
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

version="${VERSION:-$(git -C "${repo_root}" describe --tags --always --dirty 2>/dev/null || true)}"
commit="$(git -C "${repo_root}" rev-parse HEAD 2>/dev/null || true)"
if [[ -n "${commit}" && -n "$(git -C "${repo_root}" status --porcelain 2>/dev/null)" ]]; then
  commit="${commit}-dirty"
fi

echo "Building ${tag} for ${platform}"
echo "  version:         ${version:-dev}"
echo "  connectors:      ${connectors:-<all>}"

docker build \
  --platform "${platform}" \
  --file "${repo_root}/docker/Dockerfile" \
  --tag "${tag}" \
  --build-arg "CONNECTORS=${connectors}" \
  --build-arg "VERSION=${version}" \
  --build-arg "COMMIT=${commit}" \
  ${build_args[@]+"${build_args[@]}"} \
  "${repo_root}"
