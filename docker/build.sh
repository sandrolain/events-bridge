#!/usr/bin/env bash
# Build the events-bridge image with a selected set of connector plugins.
# Thin wrapper over `docker build`; see `docker/build.sh --help`.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/.." && pwd)"

usage() {
  cat <<'USAGE'
Usage: docker/build.sh [options]

Options:
  --connectors LIST       Comma-separated connector plugins to build (for example
                          "http,nats,jsonata"). Default: all connectors.
                          Unknown names fail the build.
  --platform PLATFORM     Target platform. Default: linux/amd64.
  --tag TAG               Image tag. Default: events-bridge:latest.
  --build-arg KEY=VALUE   Extra build argument, may be repeated. Use it for the
                          optional memory settings: GOFLAGS, GOMAXPROCS, GOGC, GOMEMLIMIT.
  --oci FILE              Also export the same build as an OCI archive to FILE, with
                          provenance (mode=max) and SBOM attestations, and check that
                          it holds the image loaded under --tag. Needs a docker-container
                          builder, or the docker driver on the containerd image store.
                          Needs jq and tar.

Environment:
  VERSION                 Version reported by --version and by the image label.
                          Default: "git describe" of the repository.
  BUILDX_BUILDER          Builder to use. Default with --oci: the current buildx builder.
  -h, --help              Show this help and exit.

Examples:
  docker/build.sh
  docker/build.sh --connectors http,nats,jsonata --tag events-bridge:subset
  docker/build.sh --platform linux/arm64
  docker/build.sh --build-arg GOFLAGS=-p=1 --build-arg GOMAXPROCS=1 \
                  --build-arg GOGC=30 --build-arg GOMEMLIMIT=768MiB
  BUILDX_BUILDER=ci-builder docker/build.sh --oci dist/events-bridge-oci.tar
USAGE
}

connectors=""
platform="linux/amd64"
tag="events-bridge:latest"
oci_file=""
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
    --oci)
      [[ $# -ge 2 && -n "$2" ]] || { echo "error: --oci requires a FILE" >&2; exit 2; }
      oci_file="$2"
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

# Arguments shared by the image build and the OCI export, so both hit the same cache.
common_args=(
  --platform "${platform}"
  --file "${repo_root}/docker/Dockerfile"
  --tag "${tag}"
  --build-arg "CONNECTORS=${connectors}"
  --build-arg "VERSION=${version}"
  --build-arg "COMMIT=${commit}"
)
if [[ ${#build_args[@]} -gt 0 ]]; then
  common_args+=("${build_args[@]}")
fi

if [[ -n "${oci_file}" ]]; then
  for tool in jq tar; do
    command -v "${tool}" >/dev/null 2>&1 || { echo "error: --oci needs ${tool} in PATH" >&2; exit 1; }
  done
  docker buildx version >/dev/null 2>&1 || { echo "error: --oci needs docker buildx" >&2; exit 1; }

  # Attestations and OCI export need a docker-container builder, or the docker driver
  # on the containerd image store. Fail before the build starts.
  builder_info="$(docker buildx inspect 2>/dev/null || true)"
  builder_driver="$(awk -F': *' '$1 == "Driver" { print $2; exit }' <<< "${builder_info}")"
  if [[ -z "${builder_driver}" ]]; then
    echo "error: cannot read the current buildx builder (see: docker buildx ls)" >&2
    exit 1
  fi
  if [[ "${builder_driver}" == "docker" ]]; then
    driver_status="$(docker info --format '{{json .DriverStatus}}' 2>/dev/null || true)"
    case "${driver_status}" in
      *io.containerd.snapshotter*) ;;
      *)
        echo "error: --oci needs a docker-container builder: the docker driver without the containerd image store cannot export OCI archives or attestations" >&2
        echo "  create one with: docker buildx create --name events-bridge --driver docker-container --use" >&2
        exit 1
        ;;
    esac
  fi
fi

echo "Building ${tag} for ${platform}"
echo "  version:         ${version:-dev}"
echo "  connectors:      ${connectors:-<all>}"
if [[ -n "${oci_file}" ]]; then
  echo "  oci archive:     ${oci_file}"
fi

if [[ -z "${oci_file}" ]]; then
  docker build "${common_args[@]}" "${repo_root}"
  exit 0
fi

# "docker build" ignores the builder selected with "docker buildx use", so both builds use buildx:
# the archive then comes from the cache of the loaded image.
docker buildx build --load "${common_args[@]}" "${repo_root}"

mkdir -p "$(dirname "${oci_file}")"
docker buildx build "${common_args[@]}" \
  --provenance=mode=max \
  --sbom=true \
  --output "type=oci,dest=${oci_file}" \
  "${repo_root}"

# The archive must hold the image loaded under --tag: the same rootfs diff IDs.
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT
tar -xf "${oci_file}" -C "${tmp_dir}"

# Prints the config digest of each image manifest under a blob, skipping attestations.
image_configs() {
  local digest="$1" file media child
  file="${tmp_dir}/blobs/sha256/${digest#sha256:}"
  media="$(jq -r '.mediaType // ""' "${file}")"
  case "${media}" in
    *index*|*list*)
      while IFS= read -r child; do
        if [[ -n "${child}" ]]; then
          image_configs "${child}"
        fi
      done < <(jq -r '.manifests[] | select((.annotations["vnd.docker.reference.type"] // "") != "attestation-manifest") | .digest' "${file}")
      ;;
    *)
      jq -r '.config.digest' "${file}"
      ;;
  esac
}

configs="$(while IFS= read -r top; do image_configs "${top}"; done < <(jq -r '.manifests[].digest' "${tmp_dir}/index.json"))"
config_count="$(printf '%s\n' "${configs}" | sed '/^$/d' | wc -l | tr -d ' ')"
if [[ "${config_count}" != "1" ]]; then
  echo "error: the OCI archive ${oci_file} must hold exactly one image, found ${config_count}" >&2
  exit 1
fi

archive_layers="$(jq -c '.rootfs.diff_ids' "${tmp_dir}/blobs/sha256/${configs#sha256:}")"
loaded_layers="$(docker image inspect --format '{{json .RootFS.Layers}}' "${tag}" | jq -c '.')"
if [[ "${archive_layers}" != "${loaded_layers}" ]]; then
  echo "error: the OCI archive ${oci_file} does not match the image ${tag}" >&2
  echo "  archive: ${archive_layers}" >&2
  echo "  image:   ${loaded_layers}" >&2
  exit 1
fi
echo "OCI archive ${oci_file} matches ${tag}"
