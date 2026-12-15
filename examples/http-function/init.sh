#!/bin/sh
set -eu

RESET_FUNCTION=false
if [ "$#" -gt 1 ] || { [ "$#" -eq 1 ] && [ "$1" != "--reset-function" ]; }; then
	echo "Usage: $0 [--reset-function]" >&2
	exit 2
fi
[ "$#" -eq 0 ] || RESET_FUNCTION=true

EXAMPLE_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
cd "$EXAMPLE_DIR"
docker compose -f compose.yaml build git-http
docker compose -f compose.yaml up -d git-http

attempt=0
until curl -fsS http://127.0.0.1:13000/health >/dev/null; do
	attempt=$((attempt + 1))
	if [ "$attempt" -ge 60 ]; then
		echo "Git HTTP server did not become ready at http://127.0.0.1:13000" >&2
		exit 1
	fi
	sleep 2
done

if [ "$RESET_FUNCTION" = true ]; then
	docker compose --profile init run --rm --entrypoint sh git-seed \
		-c 'rm -rf /var/lib/git/repos/function-demo/hello.git'
fi
docker compose --profile init run --rm git-seed

echo "Initialized function-demo/hello at http://127.0.0.1:13000/git/function-demo/hello.git"
echo "Next: docker compose -f compose.yaml up -d --build"
