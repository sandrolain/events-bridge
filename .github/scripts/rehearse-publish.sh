#!/usr/bin/env bash
# Rehearses a publication against a throwaway registry.
#
# Publishes the archives and verifies the index. Publishing the same archives again must
# succeed, and publishing other content under the same version must fail. Neither changes a tag.
#
# Usage: rehearse-publish.sh IMAGE VERSION TAGS ARCHIVE...
set -euo pipefail

die() {
  echo "rehearse-publish: $*" >&2
  exit 1
}

(($# >= 4)) || die "usage: rehearse-publish.sh IMAGE VERSION TAGS ARCHIVE..."
image="$1"
version="$2"
tags="$3"
shift 3

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tls=()
case "${image%%/*}" in
  localhost | localhost:* | 127.0.0.1 | 127.0.0.1:*) tls=(--tls-verify=false) ;;
esac

# Lists each tag with its digest, so that a changed tag shows.
snapshot() {
  local t hash
  skopeo list-tags "${tls[@]}" "docker://$image" | jq -r '(.Tags // [])[]' | sort |
    while read -r t; do
      hash="$(skopeo inspect "${tls[@]}" --raw "docker://$image:$t" | sha256sum)"
      echo "$t sha256:${hash%% *}"
    done
}

echo "first publication"
"$here/publish-image.sh" --image "$image" --version "$version" --tags "$tags" "$@"
"$here/verify-index.sh" "$image:$version" linux/amd64 linux/arm64

before="$(snapshot)"
log="$(mktemp)"
trap 'rm -f "$log"' EXIT
echo "same content again, which must succeed"
"$here/publish-image.sh" --image "$image" --version "$version" --tags "$tags" "$@"
[[ "$before" == "$(snapshot)" ]] || die "publishing the same content changed the tags"

echo "other content for the same version, which must fail"
if "$here/publish-image.sh" --image "$image" --version "$version" --tags "$tags" "$1" >"$log" 2>&1; then
  cat "$log" >&2
  die "the version was overwritten"
fi
grep -q "already exists with other content" "$log" || {
  cat "$log" >&2
  die "the publication failed for another reason"
}
after="$(snapshot)"
[[ "$before" == "$after" ]] || die "the refused publication changed the tags"

echo "rehearsal passed: tags unchanged"
echo "$after"
