#!/bin/sh
# Prepares the example: starts the Git server, creates one repository for each function from
# functions/, and writes the group of the engine socket to .env.
set -eu

RESET=false
if [ "$#" -gt 1 ] || { [ "$#" -eq 1 ] && [ "$1" != "--reset-functions" ]; }; then
	echo "Usage: $0 [--reset-functions]" >&2
	exit 2
fi
[ "$#" -eq 0 ] || RESET=true

cd "$(dirname -- "$0")"

# compose.yaml needs a value before the group is known. No command here uses it.
export DOCKER_GID="${DOCKER_GID:-0}"

docker compose build git-http
docker compose up -d --wait git-http

# The group is the one that a container sees, which can differ from the one on this machine.
gid=$(docker compose --profile init run --rm -T -v /var/run/docker.sock:/var/run/docker.sock \
	--entrypoint stat git-seed -c %g /var/run/docker.sock)
touch .env
rest=$(grep -v '^DOCKER_GID=' .env || true)
{
	[ -z "$rest" ] || printf '%s\n' "$rest"
	printf 'DOCKER_GID=%s\n' "$gid"
} >.env

for name in go node python; do
	if [ "$RESET" = true ]; then
		docker compose --profile init run --rm -T --entrypoint rm git-seed \
			-rf "/var/lib/git/repos/function-demo/$name.git"
	fi
	docker compose --profile init run --rm -T \
		-e "REPOSITORY=function-demo/$name" \
		-e "SOURCE_DIR=/seed/$name" \
		-e "REMOTE_URL=http://git-http:8080/git/function-demo/$name.git" \
		git-seed
done

address=$(docker compose port git-http 8080)
echo "Repositories: http://$address/git/function-demo/{go,node,python}.git"
echo "Next: docker compose up -d --build"
