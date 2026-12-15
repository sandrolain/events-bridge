#!/bin/sh
set -eu

RESET_SITE=false
if [ "$#" -gt 1 ] || { [ "$#" -eq 1 ] && [ "$1" != "--reset-site" ]; }; then
	echo "Usage: $0 [--reset-site]" >&2
	exit 2
fi
[ "$#" -eq 0 ] || RESET_SITE=true

EXAMPLE_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
REPO_ROOT=$(CDPATH= cd -- "$EXAMPLE_DIR/../.." && pwd)
SITE_DEPLOY_ROOT="$EXAMPLE_DIR/runtime"
EB_UID=$(id -u)
EB_GID=$(id -g)
DOCKER_GID=$(docker run --rm -v /var/run/docker.sock:/var/run/docker.sock alpine:3.22 \
	sh -c "ls -ln /var/run/docker.sock | awk '{ print \$4 }'")
TRACEWAY_JWT_SECRET=$(openssl rand -hex 32)

mkdir -p "$SITE_DEPLOY_ROOT/git-cache" "$SITE_DEPLOY_ROOT/workspaces"
printf 'SITE_DEPLOY_ROOT=%s\nEB_UID=%s\nEB_GID=%s\nDOCKER_GID=%s\nTRACEWAY_JWT_SECRET=%s\n' \
	"$SITE_DEPLOY_ROOT" "$EB_UID" "$EB_GID" "$DOCKER_GID" "$TRACEWAY_JWT_SECRET" > "$EXAMPLE_DIR/.env"

cd "$EXAMPLE_DIR"
SITE_CACHE="$SITE_DEPLOY_ROOT/git-cache"
if [ -d "$SITE_CACHE/.git" ]; then
	CACHE_REMOTE=$(git -C "$SITE_CACHE" remote get-url origin 2>/dev/null || true)
	if [ "$CACHE_REMOTE" != "http://git-http:8080/git/site-demo/site.git" ]; then
		docker compose -f compose.yaml stop events-bridge
		rm -rf "$SITE_CACHE"
	fi
fi
docker compose -f compose.yaml build git-http
docker compose -f compose.yaml up -d git-http
attempt=0
until curl -fsS http://127.0.0.1:3000/health >/dev/null; do
	attempt=$((attempt + 1))
	if [ "$attempt" -ge 60 ]; then
		echo "Git HTTP server did not become ready at http://127.0.0.1:3000" >&2
		exit 1
	fi
	sleep 2
done

if [ "$RESET_SITE" = true ]; then
	docker compose --profile init run --rm --entrypoint sh git-seed \
		-c 'rm -rf /var/lib/git/repos/site-demo/site.git'
fi
docker compose --profile init run --rm git-seed

echo "Initialized site-demo/site at http://127.0.0.1:3000/git/site-demo/site.git"
echo "Workspace bind root: $SITE_DEPLOY_ROOT"
echo "Next: docker compose -f compose.yaml up -d --build"
