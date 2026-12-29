# Changelog

User-visible changes of Events Bridge. Versions follow [Semantic Versioning](https://semver.org); before `1.0.0` a minor release can contain breaking changes.

## Unreleased

Draft for `v0.2.0`: every change since `v0.1`.

### Upgrade from v0.1

1. Move the `target` section to the end of `runners`.
2. Rebuild every external connector plugin against this version.
3. Run `events-bridge --validate` with the **new** executable. `v0.1` ignores the flag and starts the bridge.
4. Read the breaking changes for the connectors you use.

### Breaking changes

#### Configuration

- The `target` section was removed. Use a runner of the same type as the last entry of `runners`.
- A first argument that does not start with `-` must be a command. `function-manager` is the only one; anything else stops startup.
- Unknown configuration keys stop startup instead of being ignored.
- `LOG_LEVEL` now works and defaults to `info`. Earlier builds always logged at debug level. An unknown value stops startup.
- JWT options in the HTTP, NATS and MQTT sources use their documented defaults. An omitted `claimPrefix` is `eb-jwt-`, so `sub` becomes `eb-jwt-sub`; set `claimPrefix: ""` to keep the old keys. An omitted `clockSkew` is `60s`.
- In the PostgreSQL `connString` and the HTTP source credentials, values starting with `env:` or `file:` are read as references.
- Every source message is limited to 10 MB of payload, 1000 metadata entries and 1 MB of metadata.
- Options were renamed so that byte limits end in `Bytes` and environment variables use `env`. Old names stop startup with an error that names the option. Defaults are unchanged.

  | Connector | Before | After |
  |---|---|---|
  | `cli` | `envs` | `env` |
  | `cli` | `maxOutputSize` | `maxOutputBytes` |
  | `coap` | `maxPayloadSize` | `maxPayloadBytes` |
  | `coap` | `tlsCertFile`, `tlsKeyFile` | `tls.certFile`, `tls.keyFile` |
  | `expr`, `jsonlogic` | `maxInputSize`, `maxOutputSize` | `maxInputBytes`, `maxOutputBytes` |
  | `grpc` | `maxReceiveMessageSize` | `maxReceiveMessageBytes` |
  | `http` source | `maxBodySize`, `maxHeaderSize`, `maxResponseSize` | `maxBodyBytes`, `maxHeaderBytes`, `maxResponseBytes` |
  | `http` runner | `maxResponseSize` | `maxResponseBytes` |
  | `jsonata` | `maxExprSize`, `maxInputSize`, `maxOutputSize`, `maxMetadataValueSize` | `maxExprBytes`, `maxInputBytes`, `maxOutputBytes`, `maxMetadataValueBytes` |
  | `jsonlogic` | `maxLogicSize` | `maxLogicBytes` |
  | `jsonschema` | `maxSchemaSize`, `maxInputSize` | `maxSchemaBytes`, `maxInputBytes` |
  | `mcp` | `maxBodySize` | `maxBodyBytes` |
  | `plugin` | `env` as a list of `KEY=value` | `env` as a map |
  | `pubsub` | `maxMessageSize` | `maxMessageBytes` |

- Options without effect were removed: `allowUndefined` in `expr`, `verifySSL` in the `git` source, and `jwt.failOnError` in the `http`, `mqtt`, `nats` and `mcp` sources. Undefined variables still evaluate to `nil`, HTTPS certificates are still verified, and these sources still reject invalid tokens.

#### Delivery

- Redis Streams, Kafka and MQTT events are acknowledged only after the pipeline succeeds. Failed events stay pending or are replayed, and can require operator intervention.

#### Connectors

- `http` runner: credential metadata such as `Authorization` and `Cookie` is no longer forwarded. Set `forwardSensitiveMetadata: true` to forward it.
- `http` runner: a response body larger than `maxResponseBytes` (default 10485760 bytes, 10 MiB) returns an error and leaves the payload unchanged. Earlier versions had no limit; raise the option if a destination returns larger responses.
- `http` source: replies no longer copy metadata into response headers, and the `eb-status` key was removed. A reply has status 200, or 204 without a body. Set `reply.status` in a runner to choose another status.
- `git` source: events list only the files changed by each commit, and `subdir` matches whole path components.
- `cli` and `wasm`: messages use the EVBF binary format. The `cli` and `cliformat` formats were removed. The `cli` runner reads the response from file descriptor 3; standard output is logged.
- `gpt` runner: the unused `batchSize` and `batchWait` options were removed.
- `es5` runner: `maxIterations` and `allowedGlobals` were removed. They never had an effect; use `timeout` to bound a script.

#### Plugins and image

- External Go plugins must be rebuilt: `Source.Produce` and `Runner.Process` receive a `context.Context`, and runners receive `*message.RunnerInput`.
- External gRPC plugins must change their imports and be rebuilt. The public packages are `sdk/plugin` (was `src/connectors/plugin/bootstrap`) and `sdk/plugin/proto` (was `src/connectors/plugin/proto`).
  - The `Target` call was removed, and so were the `Result` enum and `ShutdownReq.wait`. Use `Runner`.
  - `Start` returns an error, and returns `nil` after a shutdown instead of ending the process.
  - `Setup` receives a `context.Context`. The plugin is ready when it returns `nil`; `SetReady` was removed.
  - `GenerateId` is now `GenerateID`, and `ResponseMessage` is now `NewMessage`. The `Status` and `Shutdown` overrides and the status helpers were removed.
- When a gRPC plugin stops, the bridge waits up to its `timeout` for the process to exit before killing it.
- External plugin servers that provide a source must implement the ACK and NAK calls. Plugin files must be regular files, not symbolic links, and not writable by group or others.
- The container image is based on Alpine. External plugins must be built against musl, and the `cli` connector finds BusyBox tools.
- There is one container image, without variants or a Go toolchain. The build arguments `WITH_DOCKER_CLI` and `WITH_GO_TOOLCHAIN` and the `docker/build.sh` options `--with-docker-cli` and `--with-go-toolchain` were removed.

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
- **Operations:** `--version` prints the version, commit and Go version, and the startup log contains the same values. `--validate` checks a configuration offline. Container builds can select connectors.
- **Image:** one image serves the bridge and `function-manager`. It always contains the Docker CLI and `buildx`, has a socket directory owned by UID 1000, and lists the licences of the added programs in `/app/THIRD_PARTY_NOTICES.txt`. Its entry point runs `events-bridge` for flags and `function-manager`, and any other command as given.

### Changes since earlier unreleased builds

`v0.1` had no `function` runner. This section concerns only builds made from the development branch before this release, where the runner compiled Go or TypeScript itself.

Functions that read EVBF frames no longer work. Turn each one into an HTTP server that listens on the socket named in `SOCKET`, and add a Dockerfile. See the [function contract](docs/connectors/function.md#function-contract). Removed options stop startup.

| Before | Now |
|---|---|
| `runtime`, `typescriptEntryPoint` | removed; the Dockerfile defines the build |
| `releasePath` | removed; images and the `socketVolume` volume |
| | `name`, new and required |
| `invokeTimeout` (`30s`) | `timeout` (`30s`) |
| `buildTimeout` (`5m`) | `buildTimeout` (`10m`) |
| `pollInterval` (`1m`) | same default; `0` is no longer accepted |
| `buildSandbox.mode`, `.engine`, `.binary`, `.images` | removed; images are built by the Docker engine, with network access |
| `memoryLimit` (bytes, unlimited by default) | `memory` (for example `256m`, the default) |
| `cpuTime` | removed; `cpus` limits the processors, not the CPU time |
| `maxSourceFiles`, `maxSourceBytes` | `maxFiles` and `maxBytes` in `source.options` |
| `maxBodyBytes`, `maxFrameBytes`, `maxEnvelopeBytes` | removed; `maxResponseBytes` limits the response, and event metadata is limited to 8192 bytes |
| `maxBuildOutputBytes` | removed |
| `captureOutput` | removed; the output is in the container logs |
| `buildEnvironment` | removed; use `ENV` or `ARG` in the Dockerfile |
| `env`, or `environment` | `env` |

The `examples/http-function` example changed too: its path `/function` is now `/go`, `/node` and `/python`. Its [README](examples/http-function/README.md#if-you-used-the-previous-example) lists the leftovers to remove.

### Fixed

- The `http` source no longer answers an empty 202 at random when the pipeline produced a reply.
- A pipeline whose connector reports a fault is always restarted under its `restart` policy. Before, it could occasionally stop without an error.
- The `kafka` runner returns an error for an empty broker list instead of panicking.
- `coap` source: an event that finishes after the request timed out no longer blocks its pipeline, and it keeps its own message ID and metadata.
- `plugin` source: an error on the event stream, or the death of the plugin process, now restarts the pipeline with its restart policy. Before, the bridge logged the error forever and the pipeline received no more events. A plugin that keeps failing stops the bridge when the restart limit is exceeded.
- `plugin` connector: with `output: true`, a line longer than 64 KiB is split into several lines. Before, it stopped the forwarding and could kill the plugin.
- `cli` connector on macOS: a command that already ended no longer fails at random with "operation not permitted".
- The dashboard storage limit also applies to component logs.
- PostgreSQL table creation and migration run in one transaction with an advisory lock.

### Security

- The image ships Docker CLI 29.10.2 and buildx 0.39.1, which is built from source with fixed versions of Go, `golang.org/x/net` and `moby/go-archive`. It applies the Alpine updates available at build time.
- CI scans the runtime image and fails on fixable high or critical vulnerabilities.

### Known limitations

- The `es5` runner is not a complete sandbox. Run only trusted scripts.
- Replicas share no state. See [Running several processes](docs/operations.md#running-several-processes) before starting more than one.
