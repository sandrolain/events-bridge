#!/usr/bin/env bash
# Tests release-plan.sh in a temporary repository with a fake origin/main.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
plan="$here/release-plan.sh"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

export GIT_AUTHOR_NAME=test GIT_AUTHOR_EMAIL=test@example.invalid
export GIT_COMMITTER_NAME=test GIT_COMMITTER_EMAIL=test@example.invalid

repo="$work/repo"
git init -q -b main "$repo"
cd "$repo"
git commit -q --allow-empty -m "main"
main_sha="$(git rev-parse HEAD)"
git update-ref refs/remotes/origin/main "$main_sha"
# A commit that is not reachable from origin/main.
side_sha="$(git commit-tree "$(git rev-parse 'HEAD^{tree}')" -p HEAD -m "side")"

failures=0
passes=0
output=""
rc=0

# Runs the plan for one event and stores its exit status and outputs.
run_plan() {
  local out="$work/output"
  : >"$out"
  rc=0
  GITHUB_OUTPUT="$out" EVENT_NAME="$1" REF="$2" SHA="$3" "$plan" >"$work/log" 2>&1 || rc=$?
  output="$(cat "$out")"
}

pass() {
  passes=$((passes + 1))
  echo "ok   $1"
}

fail() {
  failures=$((failures + 1))
  echo "FAIL $1"
  sed 's/^/     /' "$work/log"
}

# expect_plan NAME EVENT REF SHA VERSION PUBLISH TAGS
expect_plan() {
  local expected
  expected="$(printf 'version=%s\npublish=%s\ntags=%s' "$5" "$6" "$7")"
  run_plan "$2" "$3" "$4"
  if [[ "$rc" -eq 0 && "$output" == "$expected" ]]; then
    pass "$1"
  else
    fail "$1 (exit $rc, got: $(tr '\n' ' ' <<<"$output"), want: $(tr '\n' ' ' <<<"$expected"))"
  fi
}

# expect_fail NAME EVENT REF SHA MESSAGE: the run must fail with MESSAGE and write no output.
expect_fail() {
  run_plan "$2" "$3" "$4"
  if [[ "$rc" -ne 0 && -z "$output" ]] && grep -qF "$5" "$work/log"; then
    pass "$1"
  else
    fail "$1 (exit $rc, outputs: '$output')"
  fi
}

tag_at() {
  git tag "$1" "$2" || { echo "cannot create tag $1" >&2; exit 1; }
}

# Final release from main, with no other tags.
tag_at v1.0.0 "$main_sha"
expect_plan "final v1.0.0 is published as 1.0.0, 1.0, 1 and latest" \
  push refs/tags/v1.0.0 "$main_sha" v1.0.0 true "1.0.0,1.0,1,latest"

tag_at v1.1.0-rc.1 "$main_sha"
expect_plan "release candidate is built but not published" \
  push refs/tags/v1.1.0-rc.1 "$main_sha" v1.1.0-rc.1 false "1.1.0-rc.1"
git tag -d v1.1.0-rc.1 >/dev/null

# Malformed tags must fail before anything is built or published.
for bad in v1 v1.2 v01.2.3 v1.2.3-beta v1.2.3-rc.0x v1.2.3-rc.01 'v1.2.3;echo'; do
  tag_at "$bad" "$main_sha"
  expect_fail "malformed tag '$bad' fails" push "refs/tags/$bad" "$main_sha" "is neither vX.Y.Z nor"
  git tag -d "$bad" >/dev/null
done

# A tagged commit outside origin/main must fail.
tag_at v9.9.9 "$side_sha"
expect_fail "tag on a commit outside origin/main fails" push refs/tags/v9.9.9 "$side_sha" "outside origin/main"
git tag -d v9.9.9 >/dev/null

expect_plan "workflow_dispatch is a rehearsal" \
  workflow_dispatch refs/heads/main "$main_sha" v0.0.0-rehearsal false "0.0.0-rehearsal"
expect_plan "pull_request is a rehearsal" \
  pull_request refs/pull/7/merge "$main_sha" v0.0.0-rehearsal false "0.0.0-rehearsal"
expect_fail "push to a branch fails" push refs/heads/main "$main_sha" "must be a tag"
expect_fail "unsupported event fails" schedule refs/heads/main "$main_sha" "unsupported event"

# Monotonic tags: an older patch after a newer minor keeps only the patch and minor tags.
tag_at v1.1.0 "$main_sha"
tag_at v1.0.1 "$main_sha"
expect_plan "older patch after newer minor keeps only 1.0.1 and 1.0" \
  push refs/tags/v1.0.1 "$main_sha" v1.0.1 true "1.0.1,1.0"
expect_plan "newest 1.1.0 gets every tag" \
  push refs/tags/v1.1.0 "$main_sha" v1.1.0 true "1.1.0,1.1,1,latest"

# A later patch in the same minor blocks the older patch's minor, major and latest tags.
tag_at v1.1.1 "$main_sha"
expect_plan "1.1.0 is not moved to latest after 1.1.1 exists" \
  push refs/tags/v1.1.0 "$main_sha" v1.1.0 true "1.1.0"

# A higher major blocks latest, but the older minor and major stay correct.
tag_at v2.0.0 "$main_sha"
expect_plan "2.0.0 is the latest" \
  push refs/tags/v2.0.0 "$main_sha" v2.0.0 true "2.0.0,2.0,2,latest"
tag_at v1.9.0 "$main_sha"
expect_plan "1.9.0 keeps the major 1 tag but not latest" \
  push refs/tags/v1.9.0 "$main_sha" v1.9.0 true "1.9.0,1.9,1"

echo
echo "$passes passed, $failures failed"
((failures == 0))
