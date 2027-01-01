# Changelog

User-visible changes of Events Bridge. Versions follow [Semantic Versioning](https://semver.org). From `1.0.0`, [Compatibility](docs/compatibility.md) lists what stays stable; before it, a minor release could contain breaking changes.

## Unreleased

### Security

- The dashboard answers `403` when the `Host` of a request is not `localhost`, an IP address or a name in the new key `dashboard.allowedHosts`. Before, a page of another site could read runs, logs and metrics through DNS rebinding. **If you open the dashboard by name, for example behind a reverse proxy, add that name.** `/api/v1/health` is exempt.

### Added

- `filesystem` runner: `releaseName: content` names a release after its content, so a new build of the same commit is published when its output changed. The default, `commit`, works as before.
- `filesystem` runner: `keepReleases` limits the number of stored releases. The default keeps all of them.
- `filesystem` runner: the `filesystem.publish.changed` metadata key tells whether the active release changed.
- `site-deploy` example: a scheduled configuration that publishes future-dated posts without a new commit.
- `retry.maxElapsed` keeps retrying an event for a period. During an outage of the destination the other events stay in the source, instead of going to `onFailure`. Unsuitable configurations are refused at startup.
- `http` runner: `retryStatusCodes` selects the statuses worth a retry, and the `Retry-After` header is respected for them. The default retries every failure, as before.
- `nats` source: with `retry.maxElapsed`, JetStream events that wait longer than `AckWait` are not delivered twice.
- The `eventsbridge.runner.waiting` metric counts the events that wait to be retried.
- `emit` runner: `delay` delivers an event later. Delayed events survive a restart.
- `emit` runner: `ttl` discards an event that has not started in time, with the new pipeline outcome `expired` and the `eb.event.expires` metadata key.
- `--validate` warns about valid configurations that can lose events. The exit code does not change.
- `docker` runner: `volumes` mounts named volumes, so jobs can keep a tool cache. The `site-deploy` example uses one for Hugo.

### Fixed

- A runner is no longer retried after the request deadline of the event has passed. Before, an expired HTTP request kept its slot for the remaining attempts.
- `site-deploy` example: the site builds again with the pinned Hugo image.
- `site-deploy` example: `dind-images` is mounted where the rootless daemon stores its data. Before, images were lost when the `docker-dind` container was removed.
- `docker` runner: the anonymous volumes of a job are removed with its container. Before, an image with a `VOLUME` left one behind at each run. Existing leftovers stay: `docker volume ls -f dangling=true` lists all unused volumes, so check what they contain before you delete any.

## 1.0.0 - 2026-12-31

Every change since `v0.1`.

### Breaking changes

[Upgrade to v1](docs/upgrade-to-v1.md) explains each change, with examples and the order of the steps.

**Without an error at startup:**

- A source replies only with `reply: true`. Before, it replied whenever there was no `target`.
- The `http` source writes header names in lowercase in metadata.
- `eb-status` was removed. Use `reply.status`, `http.status` and `coap.status`.
- The `http` source no longer copies metadata into response headers.
- Redis Streams, Kafka and MQTT events are acknowledged only after the pipeline succeeds. Failed events stay pending or are replayed, and can require operator intervention.
- The `http` runner no longer forwards credential metadata, and refuses a response larger than `maxResponseBytes`, 10 MiB by default.
- The `gpt` runner, and the `kafka`, `pubsub` and `pgsql` connectors, no longer send or store credential metadata, such as `authorization`, `cookie` and the credentials configured on the source. There is no option to restore it.
- `wasm` with `readOnlyMount: false` gives the module write access to the mount. Before, the mount was read-only.
- The `wasm` runner fails an event when the module writes more than `maxOutputBytes` to standard output, 10 MiB by default.
- Every source message is limited to 10 MB of payload, 1000 metadata entries and 1 MB of metadata.
- The `http` source closes slow and idle connections, and the `pgsql`, `mqtt` and `redis` runners apply a `timeout`. See [Time limits](docs/upgrade-to-v1.md#time-limits).
- `LOG_LEVEL` works and defaults to `info`.
- In the PostgreSQL `connString` and the `http` source credentials, values starting with `env:` or `file:` are references.
- The `git` source lists only the files changed by each commit, and `subdir` matches whole path components.
- The `gpt` runner sends `maxTokens` as `max_completion_tokens`.
- PostgreSQL connections with `sslmode=verify-ca` and no root certificate also check the host name of the server. PostgreSQL 14 and earlier are no longer supported by the driver.

**With an error at startup:**

- `target` was removed. Use a runner as the last entry of `runners`.
- The `jsonlogic` and `expr` runners were removed. Use `jsonata`; see [Removed runners](docs/upgrade-to-v1.md#removed-runners).
- `wasm` with `readOnlyMount: false` refuses an `allowedPaths` entry that is not an existing directory inside the mount.
- Unknown configuration keys, commands and flags are refused.
- An `auth`, `jwt`, `tls` or `sasl` block without `enabled: true` is refused. Before, it was ignored: requests were not checked, the connection was not encrypted, or Kafka credentials were not sent.
- The `mqtt` connector stops startup when it cannot connect within 15 seconds. Before, it retried forever without a message.
- Options were renamed so that byte limits end in `Bytes` and environment variables use `env`. Options without effect were removed. See the [table](docs/upgrade-to-v1.md#connectors).

**Programs to rebuild:**

- `cli` and `wasm` use the EVBF format, and the `cli` format was removed. Commands write their messages to file descriptor 3.
- External gRPC plugins use `sdk/plugin`, without the `Target` call. A plugin file must not be a symbolic link or writable by others.
- Go plugins (`.so`) must be rebuilt.

Users of a development build find the other changes in [From a development build](docs/upgrade-to-v1.md#from-a-development-build).

### Added

- **Pipelines:** several supervised pipelines in one process, `afterReply` runners, `onFailure` destinations, retry and error policies per runner, deduplication by key, and runner routing on metadata.
- **Derived events:** the `emit` runner and the `internal` source connect pipelines through a durable embedded queue.
- **Connectors:** `acp`, `docker`, `email`, `filesystem`, `grpc`, `jsonata`, `jsonschema`, `jwt`, `mcp`, `mongodb`, `scheduler`, `sqlite`, `telegram` and `template`.
- **Functions:** the `function` runner deploys a function with `git push`. A function is a Dockerfile and an HTTP server on a Unix socket, in any language. Events Bridge builds it, runs it in a restricted container and replaces it without stopping calls in progress. The manager runs in the bridge, or separately with `events-bridge function-manager` and `EB_FUNCTION_MANAGER=external`. It needs Docker Engine 26 or later on the same host. See [function](docs/connectors/function.md).
- **Broker database version:** the embedded queue records its format version. A file with a newer version or an unknown layout stops startup and is left unchanged.
- **Services:** runners can use shared Redis, NATS, PostgreSQL, MongoDB and SQLite services.
- **Workspaces:** files shared by the runners of one event.
- **Dashboard:** executions, component logs, broker figures and optional management of dead events. It is off by default and has no authentication; keep it on a private address.
- **Telemetry:** OTLP metrics and W3C trace context across connectors.
- **HTTP source:** webhook signature verification and route admission.
- **JWT:** keys from a local JWKS file.
- **Operations:** `--help` prints the usage. `--version` prints the version, commit and Go version, and the startup log contains the same values. `--validate` checks a configuration offline. Container builds can select connectors.
- **Image:** one image serves the bridge and `function-manager`. It always contains the Docker CLI and `buildx`, has a socket directory owned by UID 1000, and has the licence notices of its programs in `/app`: `THIRD_PARTY_NOTICES.txt` for the Alpine base and the added programs, `THIRD_PARTY_NOTICES-go.txt` for the Go modules, `THIRD_PARTY_NOTICES-npm.txt` for the npm packages of the dashboard, and `THIRD_PARTY_NOTICES-docker-cli.txt` and `THIRD_PARTY_NOTICES-buildx.txt` for the Docker CLI and buildx. Its entry point runs `events-bridge` for flags and `function-manager`, and any other command as given.

### Fixed

- A configuration path that does not exist, or is a directory, is reported with the path and the reason.
- The `http` source no longer answers an empty 202 at random when the pipeline produced a reply.
- After a connector fault, a source whose server is still down uses the next attempt of the `restart` policy. Before, the first failed attempt stopped every pipeline.
- A pipeline whose connector reports a fault is always restarted under its `restart` policy. Before, it could occasionally stop without an error.
- `http` source: idle or slow connections no longer block other callers. Before, `maxConcurrentRequests` open connections were enough to refuse every request.
- `pgsql` source: it connects again after the connection is lost. Before, it stayed silent until a restart.
- `mqtt` source: it subscribes again after a reconnection. Before, it stayed connected without receiving events.
- `nats` source: JetStream consumption continues after a server restart, a connection closed after the last attempt restarts the pipeline, and `kvKeys` watches every key instead of the first.
- `nats` runner: a connection closed after the last reconnect attempt restarts the pipeline. Before, every later event failed.
- `kafka` runner: an event no longer waits one second for its batch.
- `kafka` source: it reads partitions added after the start, and no longer stays silent when a new topic is not visible yet. It also starts faster.
- `pgsql`, `mqtt` and `coap` (DTLS) runners: a server that does not answer no longer blocks the pipeline without a limit.
- `kafka`, `pgsql` and `git` connectors: a server that accepts the connection and never answers no longer blocks startup, a restart or a clone.
- Debug logs no longer contain PostgreSQL records and notifications, or gRPC metadata.
- The `kafka` runner returns an error for an empty broker list instead of panicking.
- `coap` source: an event that finishes after the request timed out no longer blocks its pipeline, and it keeps its own message ID and metadata.
- `plugin` source: an error on the event stream, or the death of the plugin process, now restarts the pipeline with its restart policy. Before, the bridge logged the error forever and the pipeline received no more events. A plugin that keeps failing stops the bridge when the restart limit is exceeded.
- `plugin` connector: with `output: true`, a line longer than 64 KiB is split into several lines. Before, it stopped the forwarding and could kill the plugin.
- `cli` connector on macOS: a command that already ended no longer fails at random with "operation not permitted".
- The dashboard storage limit also applies to component logs.
- PostgreSQL table creation and migration run in one transaction with an advisory lock.
- `gpt` runner: it no longer overwrites metadata set by earlier runners with the source metadata.
- `mqtt` runner: with QoS 0, an event fails while the broker reconnects. Before, it was dropped without an error.
- `pgsql` connector: a JSON `null` payload returns an error instead of a panic when the message has metadata.
- `wasm` runner: the `timeout` stops a module that loops. Before, a looping module was not stopped.
- `wasm` runner: a line of module stderr longer than 64 KiB is logged in parts. Before, the buffer grew until a newline.

### Security

- `coap` source: `maxPayloadBytes` stops a block-wise upload at the block that passes the limit. Before, the check came after the complete body was in memory, so a client could make the bridge use memory without a limit.
- Updated `go-coap`, `fiber`, `pgx`, `goja`, `regexp2`, `expr` and `grpc-gateway` to versions that fix published advisories.
- The image ships Docker CLI 29.10.2 and buildx 0.39.1, which is built from source with fixed versions of Go, `golang.org/x/net` and `moby/go-archive`. It applies the Alpine updates available at build time.
- CI scans the runtime image and fails on fixable high or critical vulnerabilities.

### Known limitations

- The `es5` runner is not a complete sandbox. Run only trusted scripts.
- Replicas share no state. See [Running several processes](docs/operations.md#running-several-processes) before starting more than one.
