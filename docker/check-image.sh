#!/usr/bin/env bash
# Check a built events-bridge image: sample configuration, version and commit labels,
# bundled tools, function manager directory and third-party notices.
# It does not scan for vulnerabilities.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
config_dir="${script_dir}/config"

usage() {
  cat <<'USAGE'
Usage: docker/check-image.sh --image REF --version VERSION [--commit SHA]

Options:
  --image REF             Image to check, for example events-bridge:scan. Required.
  --version VERSION       Version that the executable and the label
                          org.opencontainers.image.version must report. Required.
  --commit SHA            Commit that the label org.opencontainers.image.revision must
                          hold. Optional: without it, the label must match the commit
                          reported by --version.
  -h, --help              Show this help and exit.

Exit status: 0 when all checks pass, 1 when a check fails, 2 on bad usage.

Examples:
  docker/check-image.sh --image events-bridge:scan --version "$(git describe --tags --always --dirty)"
  docker/check-image.sh --image events-bridge:scan --version v1.2.0 --commit "$GITHUB_SHA"
USAGE
}

image=""
version=""
commit=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --image)
      [[ $# -ge 2 && -n "$2" ]] || { echo "error: --image requires a value" >&2; exit 2; }
      image="$2"
      shift 2
      ;;
    --version)
      [[ $# -ge 2 && -n "$2" ]] || { echo "error: --version requires a value" >&2; exit 2; }
      version="$2"
      shift 2
      ;;
    --commit)
      [[ $# -ge 2 && -n "$2" ]] || { echo "error: --commit requires a value" >&2; exit 2; }
      commit="$2"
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

if [[ -z "${image}" ]]; then
  echo "error: --image is required" >&2
  usage >&2
  exit 2
fi
if [[ -z "${version}" ]]; then
  echo "error: --version is required" >&2
  usage >&2
  exit 2
fi

if ! command -v docker >/dev/null 2>&1; then
  echo "error: docker is not installed or not in PATH" >&2
  exit 1
fi

# Runs one check; on failure names it on stderr and stops.
run_check() {
  local name="$1"
  shift
  echo "Check: ${name}"
  if ! "$@"; then
    echo "error: check failed: ${name}" >&2
    exit 1
  fi
}

# Functions run with errexit disabled (they are tested by `if`), so each step returns explicitly.
check_version() {
  local reported revision label_version
  reported="$(docker run --rm "${image}" --version)" || return 1
  echo "${reported}"
  revision="$(docker inspect -f '{{index .Config.Labels "org.opencontainers.image.revision"}}' "${image}")" || return 1
  label_version="$(docker inspect -f '{{index .Config.Labels "org.opencontainers.image.version"}}' "${image}")" || return 1
  if [[ "${label_version}" != "${version}" ]]; then
    echo "label org.opencontainers.image.version is '${label_version}', expected '${version}'" >&2
    return 1
  fi
  if [[ -n "${commit}" && "${revision}" != "${commit}" ]]; then
    echo "label org.opencontainers.image.revision is '${revision}', expected '${commit}'" >&2
    return 1
  fi
  case "${reported}" in
    "events-bridge ${version} (commit ${revision}, "*) ;;
    *)
      echo "--version does not report version '${version}' and commit '${revision}'" >&2
      return 1
      ;;
  esac
}

# Every notice file must be present and non-empty; the generated ones must list a module.
# shellcheck disable=SC2016 # expanded by the shell in the container
notices_script='
for f in /app/THIRD_PARTY_NOTICES.txt /app/THIRD_PARTY_NOTICES-go.txt \
    /app/THIRD_PARTY_NOTICES-npm.txt /app/THIRD_PARTY_NOTICES-buildx.txt \
    /app/THIRD_PARTY_NOTICES-docker-cli.txt; do
  test -s "$f" || { echo "missing or empty: $f" >&2; exit 1; }
done
for f in /app/THIRD_PARTY_NOTICES-go.txt /app/THIRD_PARTY_NOTICES-npm.txt \
    /app/THIRD_PARTY_NOTICES-buildx.txt /app/THIRD_PARTY_NOTICES-docker-cli.txt; do
  grep -q "^Version: " "$f" || { echo "no module listed in: $f" >&2; exit 1; }
done'

run_check "sample configuration validates" \
  docker run --rm \
    -v "${config_dir}:/app/config:ro" \
    -e EB_CONFIG_FILE_PATH=/app/config/config.yaml \
    "${image}" /app/events-bridge --validate

run_check "version of the executable and image labels" check_version

run_check "Docker CLI" docker run --rm "${image}" docker --version
run_check "Docker buildx plugin" docker run --rm "${image}" docker buildx version
run_check "function manager directory" \
  docker run --rm "${image}" \
    sh -c 'test "$(stat -c "%u:%g %a" /run/events-bridge/functions)" = "1000:1000 700"'
run_check "function manager configuration" \
  docker run --rm \
    -v "${config_dir}:/app/config:ro" \
    "${image}" function-manager --validate

run_check "third-party notices" \
  docker run --rm --entrypoint /bin/sh "${image}" -c "${notices_script}"

echo "All image checks passed: ${image}"
