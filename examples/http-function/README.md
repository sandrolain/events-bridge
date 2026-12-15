## Local HTTP function staging

This example runs a minimal anonymous Git Smart HTTP server, one Events Bridge process, and Caddy. The Git server and Caddy ports are published only on loopback (`127.0.0.1:13000` and `127.0.0.1:18080`). The dashboard has no Caddy route or host port. No service mounts the Docker socket. Caddy reads no function files: the Function runner builds and executes immutable releases from its private writable release volume.

The pipeline in `config.yaml` is HTTP source → route → Function runner. `source.options.routes` is an ingress allowlist: it admits only `GET /function` and rejects other paths or methods before producing an event. The separate `runners[].route.metadata` rule matches `http.method: GET` and `http.path: /function`, then dispatches the admitted event to the Function runner as the terminal runner. HTTP source route patterns use Go `net/http.ServeMux` path syntax, including wildcards such as `/items/{id}`; query strings do not participate in path matching.

The function code is seeded from `function/` into the `function-demo/hello` repository by `init.sh`. The Function runner polls `main` every five seconds, builds new commits from its local Git cache, smoke-tests each candidate over the framed protocol, and keeps the previous release active when a replacement build fails. Run the setup again to push source changes. The Git server permits anonymous clone and push for this local demo; do not expose port 13000 beyond loopback.

The bearer token in `config.yaml` is a local example value. Replace it before exposing any endpoint beyond loopback. Authentication is enforced by the HTTP source; Caddy forwards the authorization header to Events Bridge but the Function runner receives only the explicitly selected request headers.

### Requirements

- Docker Engine with the Docker Compose plugin
- `curl` and `git` on the host
- Ports 13000 and 18080 available on localhost

### Start and call

From this directory, seed the function repository and start the services:

```sh
./init.sh
docker compose -f compose.yaml up -d --build
curl --fail-with-body http://127.0.0.1:18080/function \
  -H 'Authorization: Bearer local-staging-token-change-me'
```

The response body is `Hello from the local function runner`. Check startup and build messages with:

```sh
docker compose -f compose.yaml logs -f events-bridge
```

After editing files under `function/`, seed the updated source and wait for the next poll:

```sh
./init.sh
```

You can also work directly against the Git repository:

```sh
git clone http://127.0.0.1:13000/git/function-demo/hello.git my-function
cd my-function
# Edit main.go.
git add main.go
git commit -m "Update function"
git push origin main
```

Stop the example with `docker compose -f compose.yaml down`. Add `-v` only when intentionally deleting the Git repository, function releases, and dashboard history.

`./init.sh --reset-function` recreates only the demo repository and removes its history. Plain `./init.sh` preserves history and updates tracked files idempotently.
