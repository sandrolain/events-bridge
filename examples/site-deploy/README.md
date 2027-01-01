## Git-to-static deployment example

This example runs a minimal anonymous Git Smart HTTP server, Events Bridge, Traceway, and Caddy with Docker Compose. A push to the local Git server is detected by Events Bridge's Git source, imported into an isolated workspace, built with Hugo and the Ananke theme in a container, and published by the official `filesystem` runner. The runner copies only `dist` into an immutable release, then switches the `current` symlink after the complete copy succeeds. Caddy mounts the assets volume read-only. Events Bridge exports distributed traces over OTLP/HTTP to the local Traceway container.

The sample site, **Slow Routes**, is a fictional editorial journal with a homepage, field-note index, three guides, tags, and an about page. Hugo uses Ananke v2.23.0 as a pinned Hugo Module. The build container uses the official Hugo v0.171.2 image, which supplies Hugo, Go, and Git for resolving modules.

The runner reads `sourcePath` from the workspace and publishes to the configured `publishPath`. `maxFiles` and `maxBytes` bound each release; links and special files are rejected. Published files use mode `0644` and directories use `0755`. A failed build or copy leaves the previous `current` release active. Successful runs add `filesystem.publish.release` and `filesystem.publish.path` metadata. `keepReleases: 5` keeps the active release and the four activated before it.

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
- `curl`, `git`, and `openssl` on the host; Hugo is provided by the build container
- Ports 3000, 8080, 8081 and 8082 available on localhost
- The dashboard assets, which the image embeds: run `task dashboard-build` once from the repository root

### Start

From this directory, initialize the local Git service and seed its site repository:

```sh
./init.sh --reset-site
docker compose -f compose.yaml up -d --build
docker compose -f compose.yaml logs -f events-bridge
```

`--reset-site` recreates only the `site-demo/site` repository from `site-source`; it removes that repository history. Dashboard history and published releases remain in their volumes. Run `./init.sh` without the flag to preserve repository history and update the demo source. The setup is repeatable and pushes without credentials.

Open [http://site.localhost:8080](http://site.localhost:8080) for the published site, [http://localhost:8081](http://localhost:8081) for the local operations dashboard, and [http://localhost:8082](http://localhost:8082) for Traceway. Sign in to Traceway with `admin@events-bridge.example` and `events-bridge-demo-password`, then open the **Events Bridge** project and its **Spans** view. A pushed Git commit produces a `pipeline` span with a child `runner.attempt` span. The Git repository is available at `http://localhost:3000/git/site-demo/site.git`.

Traceway uses a pinned SQLite image and stores its account and trace data in the `traceway-data` volume. `SQLITE_CACHE_SIZE_MB` limits the telemetry database cache for a small local container. The bootstrap file creates the local demo account and OpenTelemetry project on the first start. `init.sh` generates the required JWT signing secret in the ignored `.env` file. Trace export uses the project token from the local example configuration and sends only the trace signal.

### Push a change

Clone the seeded repository and push a commit:

```sh
git clone http://localhost:3000/git/site-demo/site.git my-site
cd my-site
```

Edit `hugo.toml` or the Markdown files under `content/`, then commit and push:

```sh
git add .
git commit -m "Update site"
git push origin main
```

The Git source polls every five seconds and snapshots each selected commit into the message workspace. The Docker runner executes Hugo in that workspace and writes the generated site to `dist`; `--cleanDestinationDir` removes stale files before the build. The filesystem runner publishes that directory under the source commit hash, so retrying the same commit reuses its release. Follow the Events Bridge logs until both the Docker and filesystem runners succeed, then refresh the site. `runtime/git-cache` stores the source's local clone; workspaces are removed after each processing attempt.

### Publish future-dated posts

Hugo leaves out a page whose date is in the future. The page appears only when the site is built again after that date, also if nothing was committed in the meantime. `config.scheduled.yaml` builds the `main` branch every minute instead of waiting for a push:

```sh
docker compose -f compose.yaml -f compose.scheduled.yaml up -d --build
```

Push a post dated a few minutes ahead, for example `content/field-notes/tomorrow.md`:

```markdown
---
title: Published on time
date: 2027-01-15T09:30:00+01:00
---
This page appears after its date, without another commit.
```

The next build publishes the commit without the post. The first build after the date adds it. New commits are published by the same schedule, so this configuration needs no Git source.

`releaseName: content` makes this work: the default names a release after its commit, and a second build of one commit would be ignored. It creates a release only when the generated files change. Ananke can write a different number of blank lines in two builds of the same source, so this demo sometimes creates a release without a visible change; `keepReleases` limits them. See [Release names](../../docs/connectors/filesystem.md#release-names) to check your own site.

For a real site, use a longer interval, such as `*/10 * * * *`, and set `timeZone` in the Hugo configuration if the dates have no offset. The `git` runner imports files without the Git history, so `enableGitInfo` has no effect: write `lastmod` in the pages instead.

### Local demo limits

- The Git server permits anonymous push and has no authentication. Keep its published port bound to localhost; do not expose it to an untrusted network.
- The Traceway account password and project token in `traceway-bootstrap.yaml` are fixed demonstration credentials. Keep the stack bound to localhost and replace them before adapting it for another environment.
- Events Bridge does not mount the host Docker socket. The Docker runner talks to a rootless Docker-in-Docker service (`docker-dind`) that runs the Hugo build container. The daemon keeps its images and the Hugo cache in the `dind-images` volume and sees the same `SITE_DEPLOY_ROOT` path, so workspace bind mounts resolve. The `docker-dind` service runs privileged, as rootless DinD requires on most hosts, so treat it as privileged infrastructure.
- `init.sh` reads the socket's group from a temporary Alpine container because Docker Desktop may remap the host socket GID when it is mounted.
- The dashboard records in-memory metrics for a one-hour window and persists runner history and opted-in Docker output for up to 720 hours, subject to the configured storage and output limits. This history is diagnostic and does not retain replayable events. It exports no OTLP metrics; the dashboard serves the example's local telemetry directly.
- The example image is built from `examples/site-deploy/Dockerfile`. It packages the Git source, Docker runner, and filesystem runner connectors used by this config and installs the Docker CLI in this example image only.
- The host workspace directory is mounted into Events Bridge at the same absolute path. DockerRunner passes workspace paths to the host daemon, which must be able to resolve those paths. `init.sh` writes the absolute path to the ignored `.env` file.
- The Docker and filesystem runners retry a failed call up to three total attempts, starting with a one-second delay capped at five seconds. If all attempts fail, the Git source does not durably requeue or replay that commit; dashboard history records the outcome but cannot replay the event. A later push processes the newer branch commit.
- Each pushed commit produces a release under the `site-assets` volume, and the five most recently activated ones remain.
- The first Hugo build downloads the pinned Ananke theme from GitHub, so the Docker runner needs outbound network access. Later builds find it in the cache.

### Hugo cache

The Docker runner mounts the named volume `hugo-cache` at `/cache`, where the Hugo image keeps modules and processed images. It belongs to the inner daemon, not to the host. To start again with an empty cache:

```sh
docker compose -f compose.yaml stop events-bridge
docker compose -f compose.yaml exec docker-dind docker -H tcp://127.0.0.1:2375 volume rm hugo-cache
docker compose -f compose.yaml start events-bridge
```

### Stop and reset

Stop containers while retaining Git repositories, Traceway traces, dashboard history, and published releases:

```sh
docker compose -f compose.yaml down
```

Remove the named volumes to reset Git repositories, Traceway accounts and traces, all published releases, the images of the inner daemon, and the Hugo cache:

```sh
docker compose -f compose.yaml down -v
```
