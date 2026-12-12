#!/bin/sh
set -eu

RESET_SITE=false
if [ "$#" -gt 1 ] || { [ "$#" -eq 1 ] && [ "$1" != "--reset-site" ]; }; then
	echo "Usage: $0 [--reset-site]" >&2
	exit 2
fi
if [ "$#" -eq 1 ]; then
	RESET_SITE=true
fi

EXAMPLE_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
REPO_ROOT=$(CDPATH= cd -- "$EXAMPLE_DIR/../.." && pwd)
SITE_DEPLOY_ROOT="$EXAMPLE_DIR/runtime"
EB_UID=$(id -u)
EB_GID=$(id -g)
# Docker Desktop may remap the socket GID inside containers; use the mounted view.
DOCKER_GID=$(docker run --rm -v /var/run/docker.sock:/var/run/docker.sock alpine:3.22 \
	sh -c "ls -ln /var/run/docker.sock | awk '{ print \$4 }'")
TRACEWAY_JWT_SECRET=$(openssl rand -hex 32)
GITEA_URL=http://127.0.0.1:3000
GITEA_API=http://127.0.0.1:3000/api/v1
GITEA_USER=site-demo
GITEA_PASSWORD=site-demo-password

mkdir -p "$SITE_DEPLOY_ROOT/git-cache" "$SITE_DEPLOY_ROOT/workspaces" "$REPO_ROOT/context/tmp"
printf 'SITE_DEPLOY_ROOT=%s\nEB_UID=%s\nEB_GID=%s\nDOCKER_GID=%s\nTRACEWAY_JWT_SECRET=%s\n' \
	"$SITE_DEPLOY_ROOT" "$EB_UID" "$EB_GID" "$DOCKER_GID" "$TRACEWAY_JWT_SECRET" > "$EXAMPLE_DIR/.env"

cd "$EXAMPLE_DIR"
docker compose -f compose.yaml up -d gitea

attempt=0
until curl -fsS "$GITEA_API/version" >/dev/null; do
	attempt=$((attempt + 1))
	if [ "$attempt" -ge 60 ]; then
		echo "Gitea did not become ready at $GITEA_URL" >&2
		exit 1
	fi
	sleep 2
done

if ! curl -fsS "$GITEA_API/users/$GITEA_USER" >/dev/null; then
	docker compose -f compose.yaml exec -T --user git gitea \
		gitea --work-path /data/gitea --config /data/gitea/conf/app.ini admin user create \
		--username "$GITEA_USER" --password "$GITEA_PASSWORD" \
		--email site-demo@example.test --admin --must-change-password=false
fi

if [ "$RESET_SITE" = true ] && curl -fsS --user "$GITEA_USER:$GITEA_PASSWORD" "$GITEA_API/repos/$GITEA_USER/site" >/dev/null; then
	curl -fsS -X DELETE --user "$GITEA_USER:$GITEA_PASSWORD" "$GITEA_API/repos/$GITEA_USER/site" >/dev/null
fi

if ! curl -fsS --user "$GITEA_USER:$GITEA_PASSWORD" "$GITEA_API/repos/$GITEA_USER/site" >/dev/null; then
	curl -fsS --user "$GITEA_USER:$GITEA_PASSWORD" \
		-H 'Content-Type: application/json' \
		--data '{"name":"site","private":false,"auto_init":true,"default_branch":"main"}' \
		"$GITEA_API/user/repos" >/dev/null
fi

SEED_DIR=$(mktemp -d "$REPO_ROOT/context/tmp/site-deploy-seed.XXXXXX")
trap 'rm -rf "$SEED_DIR"' EXIT HUP INT TERM
git -c credential.helper= clone --quiet --branch main "$GITEA_URL/$GITEA_USER/site.git" "$SEED_DIR"
cp -R "$EXAMPLE_DIR/site-source/." "$SEED_DIR/"
git -C "$SEED_DIR" config user.name "Site deploy example"
git -C "$SEED_DIR" config user.email site-demo@example.test
git -C "$SEED_DIR" add .
if ! git -C "$SEED_DIR" diff --cached --quiet; then
	git -C "$SEED_DIR" commit -m "Add static site example" >/dev/null
	git -c credential.helper= -C "$SEED_DIR" push --quiet "http://$GITEA_USER:$GITEA_PASSWORD@127.0.0.1:3000/$GITEA_USER/site.git" main
fi

echo "Initialized $GITEA_USER/site on Gitea. Workspace bind root: $SITE_DEPLOY_ROOT"
echo "Next: docker compose -f compose.yaml up -d --build"
