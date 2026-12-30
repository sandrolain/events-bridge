#!/usr/bin/env bash
# Publishes OCI image archives as one multi-platform image index under several tags.
#
# Each archive is pushed by digest, with its attestation manifests, so no tag exists
# yet. The tag list is then read, and the run stops when the version tag already exists
# with other content. Only then is one index with all tags created. A version tag with the
# same content is accepted, so a run that failed after the tags can be started again.
#
# Usage: publish-image.sh --image NAME --version X.Y.Z --tags "T1,T2" ARCHIVE...
set -euo pipefail

die() {
  echo "publish-image: $*" >&2
  exit 1
}

image=""
version=""
tags=""
while (($# > 0)); do
  case "$1" in
    --image) image="${2:-}"; shift 2 ;;
    --version) version="${2:-}"; shift 2 ;;
    --tags) tags="${2:-}"; shift 2 ;;
    --) shift; break ;;
    -*) die "unknown option: $1" ;;
    *) break ;;
  esac
done
(($# > 0)) || die "no archives given"

[[ "$image" == */* && "$image" =~ ^[a-z0-9][a-z0-9._:/-]*$ ]] || die "invalid image: '$image'"
[[ "${image##*/}" != *:* ]] || die "the image must not include a tag: '$image'"
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]] || die "invalid version: '$version'"

read -r -a tag_list <<<"${tags//,/ }"
((${#tag_list[@]} > 0)) || die "no tags given"
have_version=false
for t in "${tag_list[@]}"; do
  [[ "$t" =~ ^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$ ]] || die "invalid tag: '$t'"
  if [[ "$t" == "$version" ]]; then have_version=true; fi
done
[[ "$have_version" == true ]] || die "the tags must include the version $version"

for archive in "$@"; do
  [[ -f "$archive" ]] || die "archive not found: $archive"
done

# A throwaway local registry (tests and rehearsals) is plain HTTP.
tls_copy=()
tls_read=()
case "${image%%/*}" in
  localhost | localhost:* | 127.0.0.1 | 127.0.0.1:*)
    tls_copy=(--dest-tls-verify=false)
    tls_read=(--tls-verify=false)
    ;;
esac

# The digest of an archive is the digest of its top-level index, as skopeo pushes it.
archive_digest() {
  local hash
  hash="$(skopeo inspect --raw "oci-archive:$1" | sha256sum)"
  echo "sha256:${hash%% *}"
}

# The sorted manifest digests of a raw image index.
manifests() {
  jq -r '.manifests[].digest' | sort
}

refs=()
expected=""
for archive in "$@"; do
  digest="$(archive_digest "$archive")"
  echo "pushing $(basename "$archive") by digest $digest"
  skopeo copy "${tls_copy[@]}" --multi-arch all --preserve-digests \
    "oci-archive:$archive" "docker://$image@$digest"
  pushed="$(skopeo inspect "${tls_read[@]}" --raw "docker://$image@$digest" | sha256sum)"
  [[ "sha256:${pushed%% *}" == "$digest" ]] || die "the registry does not hold $digest"
  refs+=("$image@$digest")
  expected+="$(skopeo inspect "${tls_read[@]}" --raw "docker://$image@$digest" | manifests)"$'\n'
done

# Fail closed: any listing error stops the run, except the answer that a repository
# with no tags yet gives. Registries such as registry:2 create the tags list with the
# first tag, so a run that only pushed by digest gets that answer.
list_err="$(mktemp)"
if listed="$(skopeo list-tags "${tls_read[@]}" "docker://$image" 2>"$list_err")"; then
  :
elif grep -qF "repository name not known to registry" "$list_err"; then
  listed='{"Tags":[]}'
else
  cat "$list_err" >&2
  die "cannot list the tags of $image; stopping"
fi
rm -f "$list_err"
existing="$(jq -r '(.Tags // [])[]' <<<"$listed")" || die "cannot read the tags of $image"
if grep -qxF "$version" <<<"$existing"; then
  current="$(skopeo inspect "${tls_read[@]}" --raw "docker://$image:$version" | manifests)"
  [[ "$current" == "$(sed '/^$/d' <<<"$expected" | sort)" ]] ||
    die "$image:$version already exists with other content"
  echo "$image:$version already holds these images"
fi

create_args=()
for t in "${tag_list[@]}"; do
  create_args+=(--tag "$image:$t")
done
docker buildx imagetools create "${create_args[@]}" "${refs[@]}"

# The digest of the raw index; a platform-specific inspect would depend on the host.
tag_digest() {
  local hash
  hash="$(skopeo inspect "${tls_read[@]}" --raw "docker://$image:$1" | sha256sum)"
  echo "sha256:${hash%% *}"
}

digest="$(tag_digest "$version")"
for t in "${tag_list[@]}"; do
  got="$(tag_digest "$t")"
  [[ "$got" == "$digest" ]] || die "tag $t points at $got, not $digest"
done

if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
  echo "digest=$digest" >>"$GITHUB_OUTPUT"
fi
echo "published $image at $digest with tags: ${tag_list[*]}"
