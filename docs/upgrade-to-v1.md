# Upgrade to v1

How to move an installation from `v0.1` to v1. If you use a build made from the development branch after `v0.1`, read [From a development build](#from-a-development-build) too.

## Steps

1. Keep the `v0.1` executable, its connector plugins and your configuration. You need them to go back.
2. Install v1: [build it](../README.md#installation) or use the [container image](../docker/README.md). Replace the executable and all the connector plugins together.
3. Make a copy of the configuration and change it as described in [Configuration](#configuration) and [Connectors](#connectors).
4. Check the copy with the **new** executable. `v0.1` ignores `--validate` and starts the bridge.

   ```sh
   EB_CONFIG_FILE_PATH=/path/to/config-v1.yaml ./bin/events-bridge --validate
   ```

   An error names the key that it does not accept. Repeat until the exit code is `0`.
5. Read [Changes that validation cannot find](#changes-that-validation-cannot-find). They change results without an error.
6. Rebuild your [external plugins](#external-plugins), and your [commands and WASM modules](#commands-and-wasm-modules).
7. Stop `v0.1`, start v1 and send a test event.

To go back, stop v1 and start the old executable with the old configuration. `v0.1` has no database of its own to restore. Events that failed under v1 can still be pending in Redis Streams, Kafka or the MQTT broker.

## Changes that validation cannot find

### Replies need `source.reply`

`v0.1` answered the caller with the result whenever the configuration had no `target`. Now a source replies only with `reply: true`. Without it, an HTTP caller receives `202` with an empty body.

This concerns `http` and `coap` sources, and `nats` sources that answer requests.

```yaml
# v0.1
source:
  type: http
  options: { address: "0.0.0.0:8080", method: POST, path: /sum }
runners:
  - type: jsonlogic
    options: { logic: '{"+":[{"var":"data.a"},{"var":"data.b"}]}' }
```

```yaml
# v1
source:
  type: http
  reply: true
  options: { address: "0.0.0.0:8080", method: POST, path: /sum }
runners:
  - type: jsonlogic
    options: { logic: '{"+":[{"var":"data.a"},{"var":"data.b"}]}' }
```

A `nats` source also needs `mode: request` to answer requests. See [`nats`](connectors/nats.md).

If your configuration had a `target`, leave `reply` out: the caller receives `202` as before. With `reply: true`, it would receive the output of the last runner.

### HTTP header names are lowercase in metadata

The `http` source wrote the metadata key `X-Tenant`; now it writes `x-tenant`. A condition on the old name does not match, and a `filterExpr` then discards every event without an error. Change the names in `ifExpr`, `filterExpr`, `*FromMetadataKey` options, scripts and modules.

```yaml
# v0.1
filterExpr: 'metadata["X-Tenant"] == "acme"'
# v1
filterExpr: 'metadata["x-tenant"] == "acme"'
```

### `eb-status` was removed

| Use in v0.1 | v1 |
|---|---|
| A runner sets `eb-status` to choose the HTTP status of the reply | Set `reply.status`, from 200 to 599 |
| Reading the status received by the `http` runner | Read `http.status` |
| Reading the code received by the `coap` runner | Read `coap.status` |

The status received by the `http` runner is no longer used for the reply. A destination that answers `201` now gives the caller `200`.

### Metadata is no longer copied into HTTP response headers

Replies of the `http` source contain only the body and the status. Only the [`function`](connectors/function.md#response) runner can set response headers.

### Failed events are delivered again

Redis Streams, Kafka and MQTT events are acknowledged only after the pipeline succeeds. A failed event stays pending or is replayed. Make the runners safe to repeat, and decide what to do with events that always fail: see [on-failure destinations](configuration.md#on-failure-destinations) and [delivery guarantees](architecture.md#delivery-guarantees-and-timeouts).

### Credentials are not forwarded

The `http` runner no longer sends credential metadata, such as `Authorization` and `Cookie`, to its destination. Set `forwardSensitiveMetadata: true` to send it, or set the credential of the destination in `headers`.

### Limits

- Every source message is limited to 10 MB of payload, 1000 metadata entries and 1 MB of metadata.
- An `http` runner response larger than `maxResponseBytes` (10485760 by default) is an error. There was no limit before.

### Time limits

- The `http` source closes slow and idle connections: see `readTimeout`, `writeTimeout` and `idleTimeout`. Raise `readTimeout` for large uploads on slow networks.
- The `pgsql` and `mqtt` runners fail an event after `timeout`, 5 seconds by default. The `redis` runner now applies its `timeout`.
- The `kafka` runner waits 10 ms to fill a batch, not 1 second.
- The `mqtt`, `kafka` and `pgsql` connectors stop startup when the server does not answer within about 15 seconds. `v0.1` waited forever. If the server can start after Events Bridge, let your service manager restart it.
- The `git` connectors stop a clone or fetch after `timeout`, 10 minutes by default. Raise it for large repositories.

### `auth`, `jwt`, `tls` and `sasl` without `enabled`

A connector refuses an `auth`, `jwt`, `tls` or `sasl` block that has settings and no `enabled: true`. `v0.1` ignored the block: requests were accepted without a check, the connection was not encrypted, or Kafka credentials were not sent. Set `enabled: true` in the block, or remove it. An explicit `enabled: false` with other settings is also refused.

The `jwt` runner needs no `enabled`.

### Log level

`LOG_LEVEL` sets the level, and the default is `info`. `v0.1` always logged at debug level. An unknown value stops startup.

### Values that start with `env:` or `file:`

In the PostgreSQL `connString` and in the credentials of the `http` source, these values are now references to an environment variable or a file.

### Git events

The `git` source lists only the files changed by each commit. `v0.1` listed every file in the repository at that commit. `subdir` matches whole path components: `doc` no longer matches `docs/`.

### `gpt` token limit

The `gpt` runner sends `maxTokens` to the API as `max_completion_tokens`. A compatible server that knows only `max_tokens` can ignore the limit.

## Configuration

### `target` became the last runner

Remove `target` and add its content as the last entry of `runners`. Keep `type`, `routines` and `options`. A target of type `none` has no replacement: remove it.

```yaml
# v0.1
source:
  type: nats
  options: { address: "localhost:4222", subject: orders }
runners:
  - type: jsonlogic
    options: { logic: '{"var":"data"}' }
target:
  type: http
  routines: 5
  options: { method: POST, url: "http://localhost:9090/orders" }
```

```yaml
# v1
source:
  type: nats
  options: { address: "localhost:4222", subject: orders }
runners:
  - type: jsonlogic
    options: { logic: '{"var":"data"}' }
  - type: http
    routines: 5
    options: { method: POST, url: "http://localhost:9090/orders" }
```

Three connectors differ between target and runner:

- `http`: the runner replaces the payload with the response body. This matters only for later runners and for `reply: true`.
- `coap`: the same, when the response has a body.
- `plugin`: the plugin must implement `Runner` instead of `Target`, and `options.config` was removed. Use `plugin.env` to pass settings.

Environment overrides change too: `EB_TARGET__OPTIONS__URL` becomes `EB_RUNNERS__1__OPTIONS__URL`, where `1` is the position of the runner, starting at 0.

### Unknown keys stop startup

`v0.1` ignored keys it did not know, so an option with a wrong name never had an effect. Remove it, or correct it:

- Names use `camelCase`. Several examples of `v0.1` contain names such as `group_id`, `client_id` and `poll_interval`; the options are `groupId`, `clientId` and `pollInterval`.
- `buffer`, `routines`, `ifExpr` and `filterExpr` belong next to `type`, and connector options such as `format` belong inside `options`.
- The `http` source has `address`, not `port`.

A corrected option starts to work, which can change behaviour. For example, a `kafka` source with `groupId` commits its offsets.

The first command-line argument must be an option or a known command. Anything else stops startup.

## Connectors

Defaults did not change, except for `format` and the `kafka` target `batchTimeout`, now `10ms`.

| Connector | v0.1 | v1 |
|---|---|---|
| `cli` | `envs` | `env` |
| `cli` | `maxOutputSize` | `maxOutputBytes` |
| `cli`, `wasm` | `format: cli` (default) | `format: evbf` (default). See [Commands and WASM modules](#commands-and-wasm-modules) |
| `coap` source | `maxPayloadSize` | `maxPayloadBytes` |
| `coap` | `tlsCertFile`, `tlsKeyFile` | `tls.certFile`, `tls.keyFile` |
| `es5` | `maxIterations`, `allowedGlobals` | removed; they had no effect. `timeout` limits a script |
| `expr` | `maxInputSize`, `maxOutputSize` | `maxInputBytes`, `maxOutputBytes` |
| `expr` | `allowUndefined` | removed; undefined variables are `nil` |
| `git` source | `verifySSL` | removed; HTTPS certificates are always verified |
| `gpt` | `batchSize`, `batchWait` | removed; they had no effect |
| `http` source | `maxBodySize` | `maxBodyBytes` |
| `jsonlogic` | `maxLogicSize`, `maxInputSize`, `maxOutputSize` | `maxLogicBytes`, `maxInputBytes`, `maxOutputBytes` |
| `plugin` | `env` as a list of `KEY=value` | `env` as a map |
| `pgsql` target | `batchSize` | removed; it had no effect |
| `pubsub` target | `maxMessageSize` | `maxMessageBytes` |
| `redis` target | `consumerGroup`, `consumerName` | removed; they had no effect |

## Commands and WASM modules

The `cli` message format was removed. Choose one:

- Rebuild the program with the Go packages `sdk/cli` or `sdk/evbf`, or implement the [EVBF format](connectors/cli.md#evbf-format).
- Set `format: json` or `format: cbor`.

In every format, a command run by the `cli` connector now writes its messages to **file descriptor 3**. Its standard output is only logged. A WASM module still writes its result to standard output.

If you cannot change the program, redirect its output with a shell:

```yaml
runners:
  - type: cli
    options:
      command: /bin/sh
      args: ["-c", "./transform >&3"]
      useShell: true
      format: json
```

## External plugins

### gRPC plugins

1. Replace the import `src/connectors/plugin/bootstrap` with `sdk/plugin`, and `src/connectors/plugin/proto` with `sdk/plugin/proto`.
2. Replace `Target` with `Runner`. The `Target` call, the `Result` enum and `ShutdownReq.wait` were removed.
3. Handle the error returned by `Start`. It returns `nil` after a shutdown and no longer ends the process.
4. Change `Setup` to accept a `context.Context`. The plugin is ready when `Setup` returns `nil`, so remove `SetReady`.
5. Rename `GenerateId` to `GenerateID` and `ResponseMessage` to `NewMessage`. Remove the `Status` and `Shutdown` overrides and the status helpers.
6. If the plugin is a source and does not use `plugin.Start`, implement the `Ack` and `Nak` calls.

The plugin file must be a regular file, not a symbolic link, and not writable by group or others. When a plugin stops, the bridge waits up to its `timeout` before killing the process.

A complete plugin is in [`examples/external-plugin`](../examples/external-plugin/). The reference is [`plugin`](connectors/plugin.md).

### Go plugins (`.so`)

Rebuild them against the v1 source, with the same Go version. `Source.Produce` and `Runner.Process` receive a `context.Context`, runners receive `*message.RunnerInput`, and `Target` was removed. These interfaces are [not stable](compatibility.md#not-stable): a gRPC plugin is easier to maintain.

## From a development build

This section concerns only builds made from the development branch after `v0.1`. These features did not exist in `v0.1`.

### Renamed and removed options

| Connector | Before | v1 |
|---|---|---|
| `grpc` | `maxReceiveMessageSize` | `maxReceiveMessageBytes` |
| `http` source | `maxHeaderSize`, `maxResponseSize` | `maxHeaderBytes`, `maxResponseBytes` |
| `http` runner | `maxResponseSize` | `maxResponseBytes` |
| `http`, `mqtt`, `nats` and `mcp` sources | `jwt.failOnError` | removed; invalid tokens are always rejected |
| `jsonata` | `maxExprSize`, `maxInputSize`, `maxOutputSize`, `maxMetadataValueSize` | `maxExprBytes`, `maxInputBytes`, `maxOutputBytes`, `maxMetadataValueBytes` |
| `jsonata` | `enableCaching`, `cacheSize`, `enableConcurrency` | removed; they had no effect |
| `jsonschema` | `maxSchemaSize`, `maxInputSize` | `maxSchemaBytes`, `maxInputBytes` |
| `mcp` | `maxBodySize` | `maxBodyBytes` |
| `adk` | the connector | removed; use [`acp`](connectors/acp.md) |

### JWT defaults

The `http`, `nats` and `mqtt` sources use the documented defaults. An omitted `claimPrefix` is `eb-jwt-`, so `sub` becomes `eb-jwt-sub`; set `claimPrefix: ""` to keep the old keys. An omitted `clockSkew` is `60s`.

### Container image

- The image is based on Alpine. Build external plugins against musl; the `cli` connector finds BusyBox tools.
- There is one image, without variants or a Go toolchain. The build arguments `WITH_DOCKER_CLI` and `WITH_GO_TOOLCHAIN`, and the options `--with-docker-cli` and `--with-go-toolchain` of `docker/build.sh`, were removed.

### Dashboard database

An earlier build cannot open a database that a later build has upgraded. Copy the file at `dashboard.databasePath` before the upgrade if you need to go back.

### Functions

Functions that read EVBF frames no longer work. Turn each one into an HTTP server that listens on the socket named in `SOCKET`, and add a Dockerfile. See the [function contract](connectors/function.md#function-contract). Removed options stop startup.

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

The `examples/http-function` example changed too: its path `/function` is now `/go`, `/node` and `/python`. Its [README](../examples/http-function/README.md#if-you-used-the-previous-example) lists the leftovers to remove.
