#!/usr/bin/env bash
# Checks that an image index holds each requested platform, with an attestation
# manifest that refers to it, and that every referenced manifest can be fetched.
#
# Usage: verify-index.sh REF PLATFORM...   e.g. ghcr.io/owner/image:1.2.3 linux/amd64
set -euo pipefail

die() {
  echo "verify-index: $*" >&2
  exit 1
}

(($# >= 2)) || die "usage: verify-index.sh REF PLATFORM..."
ref="$1"
shift
[[ "${ref##*/}" == *:* ]] || die "the reference must include a tag: '$ref'"
repo="${ref%:*}"

tls=()
case "${ref%%/*}" in
  localhost | localhost:* | 127.0.0.1 | 127.0.0.1:*) tls=(--tls-verify=false) ;;
esac

raw="$(skopeo inspect "${tls[@]}" --raw "docker://$ref")" || die "cannot read $ref"
# The digest of the raw index bytes, hashed as they are served.
digest="$(skopeo inspect "${tls[@]}" --raw "docker://$ref" | sha256sum)"
digest="sha256:${digest%% *}"

for platform in "$@"; do
  os="${platform%%/*}"
  arch="${platform#*/}"
  manifest="$(jq -r --arg os "$os" --arg arch "$arch" '
    [.manifests[]
      | select(.platform.os == $os and .platform.architecture == $arch)
      | select((.annotations["vnd.docker.reference.type"] // "") != "attestation-manifest")
      | .digest]
    | if length == 1 then .[0] else error("platform missing or duplicated") end' <<<"$raw")" ||
    die "$ref has no single manifest for $platform"

  attestations="$(jq -r --arg d "$manifest" '
    .manifests[]
    | select(.annotations["vnd.docker.reference.type"] == "attestation-manifest")
    | select(.annotations["vnd.docker.reference.digest"] == $d)
    | .digest' <<<"$raw")"
  [[ -n "$attestations" ]] || die "no attestation manifest for $platform ($manifest)"

  skopeo inspect "${tls[@]}" --raw "docker://$repo@$manifest" >/dev/null ||
    die "cannot fetch the $platform manifest $manifest"
  while IFS= read -r att; do
    skopeo inspect "${tls[@]}" --raw "docker://$repo@$att" >/dev/null ||
      die "cannot fetch the attestation $att"
  done <<<"$attestations"
  echo "verified $platform: manifest $manifest, attestations $(wc -l <<<"$attestations" | tr -d ' ')"
done

echo "index $digest of $ref holds: $*"
