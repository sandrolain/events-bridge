## Local HTTP function staging

This example runs one Events Bridge process behind Caddy. Caddy and Events Bridge share only the Compose network; the only published port is `127.0.0.1:8080`. The dashboard has no Caddy route or host port. No service mounts the Docker socket. Caddy reads no function files: the Function runner builds and executes immutable releases from its private writable release volume.

The pipeline in `config.yaml` is HTTP source → route → Function runner. `source.options.routes` is an ingress allowlist: it admits only `GET /function` and rejects other paths or methods before producing an event. The separate `runners[].route.metadata` rule matches `http.method: GET` and `http.path: /function`, then dispatches the admitted event to the Function runner as the terminal runner. HTTP source route patterns use Go `net/http.ServeMux` path syntax, including wildcards such as `/items/{id}`; query strings do not participate in path matching.

The configured filesystem source is mounted read-only and snapshotted when Events Bridge starts. Editing `function/` has no effect until the Events Bridge service restarts. The runner builds Go locally, smoke-tests each candidate over the framed protocol, and keeps the previous release active when a replacement build fails. Git is also supported by the runner; see the configuration alternative below.

The bearer token in `config.yaml` is a local example value. Replace it before exposing any endpoint beyond loopback. Authentication is enforced by the HTTP source; Caddy forwards the authorization header to Events Bridge but the Function runner receives only the explicitly selected request headers.

### Start and call

From the repository root:

```sh
docker compose -f examples/http-function/compose.yaml up -d --build
curl --fail-with-body http://127.0.0.1:18080/function \
  -H 'Authorization: Bearer local-staging-token-change-me'
```

The response body is `Hello from the local function runner`. Check startup and build messages with:

```sh
docker compose -f examples/http-function/compose.yaml logs -f events-bridge
```

Restart Events Bridge after editing the filesystem function:

```sh
docker compose -f examples/http-function/compose.yaml restart events-bridge
```

Stop the example with `docker compose -f examples/http-function/compose.yaml down`. Add `-v` only when intentionally deleting the function releases and dashboard history.

### Git source alternative

Replace the runner's nested `source` options with a Git provider and mount a writable repository cache into Events Bridge:

```yaml
source:
  type: git
  options:
    repositoryPath: /var/lib/events-bridge/git-cache
    remoteUrl: https://git.example.test/team/function.git
    branch: main
    maxFiles: 1000
    maxBytes: 16777216
```

The runner polls the configured branch every minute by default and builds each new full commit. Supply Git credentials through protected configuration or the existing environment override mechanism; do not commit credentials. The filesystem provider has no watcher and only refreshes on process startup/restart.
