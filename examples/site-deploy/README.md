## Git-to-static deployment example

This example runs Gitea, Events Bridge, and Caddy with Docker Compose. A push to Gitea is detected by Events Bridge's Git source, imported into an isolated workspace, built in a Node container, and published by the official `filesystem` runner. The runner copies only `dist` into an immutable release, then switches the `current` symlink after the complete copy succeeds. Caddy mounts the assets volume read-only.

The runner reads `sourcePath` from the workspace and publishes to the configured `publishPath`. `maxFiles` and `maxBytes` bound each release; links and special files are rejected. Published files use mode `0644` and directories use `0755`. A failed build or copy leaves the previous `current` release active. Successful runs add `filesystem.publish.release` and `filesystem.publish.path` metadata. Old releases are retained; this example does not prune them.

### Filesystem source contract

The official source can watch one existing local directory inside the Events Bridge container:

```yaml
source:
  type: filesystem
  options:
    path: /var/run/events
    include: ["*.json"]
    exclude: ["*.tmp"]
    aggregateWindow: 100ms
    emitInterval: 1s
    maxPaths: 1000
```

The watch is non-recursive and reads no file contents. `aggregateWindow` groups nearby notifications, while `emitInterval` sets the minimum time between emitted batches. Repeated notifications for one path are combined with `aggregated: true`. Each source message has empty data and a JSON string in `filesystem.event.batch`, with `changes` containing relative paths and operations. `incomplete` and `lostEvents` are also exposed as metadata keys. Either flag is true when the backend reports an overflow/error or a batch exceeds `maxPaths`; `incompleteReasons` identifies the cause. The next emitted batch carries the loss signal. These events are best-effort notifications with no ACK, NAK, replay, or recovery scan, so consumers must treat an incomplete batch as a prompt to reconcile state themselves if needed.

The watched directory must be mounted into the Events Bridge container at the configured absolute path. In this deployment example, the Git cache and workspace use the bind-mounted `SITE_DEPLOY_ROOT`, the publisher writes to `/deploy/site`, and Caddy reads the named `site-assets` volume at `/srv/sites` in read-only mode.

### Requirements

- Linux with Docker Engine and the Docker Compose plugin
- `curl` and `git` on the host
- Ports 3000 and 8080 available on localhost

### Start

From this directory, initialize the local Git service and seed its site repository:

```sh
./init.sh
docker compose -f compose.yaml up -d --build
docker compose -f compose.yaml logs -f events-bridge
```

Open [http://site.localhost:8080](http://site.localhost:8080). The Git repository is available at `http://localhost:3000/site-demo/site.git`.

### Push a change

Clone the seeded repository and push a commit:

```sh
git clone http://site-demo:site-demo-password@localhost:3000/site-demo/site.git my-site
cd my-site
```

Edit `src/index.html` or `build.mjs`, then commit and push:

```sh
git add .
git commit -m "Update site"
git push origin main
```

The Git source polls every five seconds. Follow the Events Bridge logs until the runner reports a successful publication, then refresh the site. `runtime/git-cache` stores the Git source's local clone; the build workspaces are removed after each processing attempt.

### Local demo limits

- `site-demo` credentials are fixed demonstration credentials. Keep this stack bound to localhost and replace them before adapting it for another environment.
- Events Bridge mounts `/var/run/docker.sock` and installs the Docker CLI so the Docker runner can start the Node build container. Docker socket access grants control of the host Docker daemon.
- The example image is built from `examples/site-deploy/Dockerfile`. It packages the Git, Docker, and filesystem connectors used by this config and installs the Docker CLI in this example image only.
- The host workspace directory is mounted into Events Bridge at the same absolute path. DockerRunner passes workspace paths to the host daemon, which must be able to resolve those paths. `init.sh` writes the absolute path to the ignored `.env` file.
- The Git source polls a branch and does not provide durable retries. A failed build or publication must be retriggered with another push or by restarting the example from a fresh repository state.
- Each pushed commit produces a release under the `site-assets` volume. This example does not prune old releases.

### Stop and reset

Stop containers while retaining Gitea data and releases:

```sh
docker compose -f compose.yaml down
```

Remove the named volumes to reset Gitea and all published releases:

```sh
docker compose -f compose.yaml down -v
```
