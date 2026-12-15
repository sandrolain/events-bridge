#!/bin/sh
set -eu

: "${REPOSITORY:?set REPOSITORY, for example site-demo/site}"
: "${SOURCE_DIR:?set SOURCE_DIR to the mounted demo source}"
: "${REMOTE_URL:?set REMOTE_URL to the Git HTTP endpoint}"

case "$REPOSITORY" in
	*[!a-zA-Z0-9._/-]*|/*|*..*) echo "Invalid repository path: $REPOSITORY" >&2; exit 2 ;;
esac
[ -d "$SOURCE_DIR" ] || { echo "Missing source directory: $SOURCE_DIR" >&2; exit 2; }

REPO="/var/lib/git/repos/$REPOSITORY.git"
mkdir -p "$(dirname "$REPO")"
if [ ! -d "$REPO" ]; then
	git init --bare --initial-branch=main "$REPO"
fi
git --git-dir="$REPO" config http.receivepack true
git --git-dir="$REPO" symbolic-ref HEAD refs/heads/main
chown -R www-data:www-data "$REPO"

WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT HUP INT TERM
if git ls-remote --exit-code --heads "$REMOTE_URL" main >/dev/null 2>&1; then
	git clone --quiet --branch main "$REMOTE_URL" "$WORK/repo"
	git -C "$WORK/repo" rm -r --quiet --ignore-unmatch .
else
	git -C "$WORK" init --quiet --initial-branch=main repo
	git -C "$WORK/repo" remote add origin "$REMOTE_URL"
fi
cp -R "$SOURCE_DIR"/. "$WORK/repo"/
git -C "$WORK/repo" config user.name "Events Bridge example"
git -C "$WORK/repo" config user.email events-bridge@example.test
git -C "$WORK/repo" add --all
if ! git -C "$WORK/repo" diff --cached --quiet; then
	git -C "$WORK/repo" commit --quiet -m "Update demo source"
	git -C "$WORK/repo" push --quiet origin main
fi

echo "Seeded $REPOSITORY from $SOURCE_DIR"
