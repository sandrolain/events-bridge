#!/usr/bin/env bash
# Decides what a release run does: the version, whether to publish and the image tags.
#
# Inputs (environment): EVENT_NAME, REF and SHA of the workflow run.
# Outputs: version, publish and tags, appended to GITHUB_OUTPUT (or printed when unset).
set -euo pipefail

die() {
  echo "release-plan: $*" >&2
  exit 1
}

# Writes one workflow output.
emit() {
  if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
    printf '%s=%s\n' "$1" "$2" >>"$GITHUB_OUTPUT"
  else
    printf '%s=%s\n' "$1" "$2"
  fi
}

# Succeeds when decimal string $1 is greater than $2 (no leading zeros).
num_gt() {
  if [[ ${#1} -ne ${#2} ]]; then
    [[ ${#1} -gt ${#2} ]]
  else
    [[ "$1" > "$2" ]]
  fi
}

# Succeeds when "major minor patch" $1 is greater than "major minor patch" $2.
semver_gt() {
  local -a a b
  local i
  read -r -a a <<<"$1"
  read -r -a b <<<"$2"
  for i in 0 1 2; do
    if [[ "${a[i]}" != "${b[i]}" ]]; then
      num_gt "${a[i]}" "${b[i]}"
      return
    fi
  done
  return 1
}

event="${EVENT_NAME:?EVENT_NAME is required}"
ref="${REF:?REF is required}"
sha="${SHA:?SHA is required}"

case "$event" in
  push)
    [[ "$ref" == refs/tags/* ]] || die "a push must be a tag, got $ref"
    ;;
  workflow_dispatch | pull_request)
    # Rehearsal: build, check and scan only, never publish.
    emit version v0.0.0-rehearsal
    emit publish false
    emit tags 0.0.0-rehearsal
    echo "release-plan: rehearsal for $event" >&2
    exit 0
    ;;
  *)
    die "unsupported event: $event"
    ;;
esac

tag="${ref#refs/tags/}"
if [[ "$tag" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
  final=true
elif [[ "$tag" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)-rc\.(0|[1-9][0-9]*)$ ]]; then
  final=false
else
  die "tag '$tag' is neither vX.Y.Z nor vX.Y.Z-rc.N"
fi
maj="${BASH_REMATCH[1]}"
min="${BASH_REMATCH[2]}"
pat="${BASH_REMATCH[3]}"

# The tagged commit must be released from main.
commit="$(git rev-parse --verify --quiet "$sha^{commit}")" || die "commit $sha is not in the checkout"
git rev-parse --verify --quiet refs/remotes/origin/main >/dev/null ||
  die "origin/main is missing; check out with fetch-depth 0"
git merge-base --is-ancestor "$commit" refs/remotes/origin/main ||
  die "tag $tag points at a commit outside origin/main"

version="v$maj.$min.$pat"
if [[ "$final" == false ]]; then
  # Release candidates are not published; tag them with their own version only.
  emit version "$tag"
  emit publish false
  emit tags "${tag#v}"
  echo "release-plan: release candidate $tag, not published" >&2
  exit 0
fi

# X, X.Y and latest must never move backwards: skip them when a higher final tag exists.
higher_latest=false
higher_major=false
higher_minor=false
while IFS= read -r other; do
  [[ "$other" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] || continue
  [[ "$other" != "$tag" ]] || continue
  o_maj="${BASH_REMATCH[1]}"
  o_min="${BASH_REMATCH[2]}"
  o_pat="${BASH_REMATCH[3]}"
  if semver_gt "$o_maj $o_min $o_pat" "$maj $min $pat"; then
    higher_latest=true
  fi
  if [[ "$o_maj" == "$maj" ]] && semver_gt "$o_maj $o_min $o_pat" "$maj $min $pat"; then
    higher_major=true
  fi
  if [[ "$o_maj" == "$maj" && "$o_min" == "$min" ]] && semver_gt "$o_maj $o_min $o_pat" "$maj $min $pat"; then
    higher_minor=true
  fi
done < <(git tag --list 'v*')

tags="$maj.$min.$pat"
if [[ "$higher_minor" == false ]]; then tags="$tags,$maj.$min"; fi
if [[ "$higher_major" == false ]]; then tags="$tags,$maj"; fi
if [[ "$higher_latest" == false ]]; then tags="$tags,latest"; fi

emit version "$version"
emit publish true
emit tags "$tags"
echo "release-plan: final release $version, tags $tags" >&2
