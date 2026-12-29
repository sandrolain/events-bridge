# Operations

Services, limits, running, security and deployment topology.

## Usage

### Services for runners

Services define reusable connections at the top level. Runners opt in with an
alias and explicitly grant each operation they need:

```yaml
services:
  - name: customerCache
    type: redis
    options:
      address: redis:6379
      tls:
        enabled: true
  - name: customerDb
    type: pgsql
    options:
      connString: postgres://events:local-only@postgres:5432/events?sslmode=disable
      queries:
        customerById:
          sql: SELECT id, name FROM customers WHERE id = $1
          params: [id]

runners:
  - type: es5
    options:
      path: /app/runner.js
    services:
      cache:
        ref: customerCache
        operations: [get, set, delete]
      customerDb:
        ref: customerDb
        operations: [query]
```

The supported operations are `get`, `set`, `delete`, `query`, and `exec`.
Grants belong to each runner and must list every operation explicitly; `get`
never grants `set`, and `query` never grants `exec`. Startup fails if a service
cannot perform an operation granted to a runner. Redis services accept the same
`tls` fields as the Redis runner.

| Provider | Operations |
| --- | --- |
| Redis | `get`, `set`, `delete` |
| PostgreSQL (`pgsql`) | `query` |
| NATS KV (`nats`) | `get`, `set`, `delete` |
| SQLite | `get`, `set`, `delete`, `query`, `exec` |
| MongoDB (`mongodb`) | `query`, `exec` |

`exec(name, params?)` runs a configured named write command and returns a
provider-neutral result object. `query(name, params?)` runs a configured named
read query and returns an array of row objects. Named query parameters are
bound values, not query text. PostgreSQL queries use `sql` and ordered
`params`.

Redis service options include `address`, `username`, `password`, `db`, `tls`,
and `timeout`. PostgreSQL service options include `connString`, `tls`,
`maxConns`, `minConns`, `timeout`, `maxRows`, and `queries`; each query
declares `sql` and ordered `params`. PostgreSQL source and runner `connString`
values also resolve `env:NAME` and `file:/absolute/path` when the connector is
created. Other values are literal connection strings; a literal beginning with
`env:` or `file:` is now treated as a secret reference. A configured reference
that resolves to an empty value fails connector construction.

NATS options are `address`, `username`, `password`, `tls`, `bucket`, and
`timeout`. The bucket must already exist (for example, create it with
`nats kv add <bucket>`). NATS KV supports `get`, `set`, and `delete`; `set`
with a TTL fails because NATS KV does not support per-key TTL here. Configure
the service after creating the bucket:

```yaml
services:
  - name: sessionStore
    type: nats
    options:
      address: nats:4222
      bucket: sessions
runners:
  - type: es5
    options:
      path: /app/runner.js
    services:
      sessions: {ref: sessionStore, operations: [get, set, delete]}
```

SQLite options are `path` (required), `readOnly`, `timeout`, `maxRows`,
`cleanupInterval`, `init`, and `queries`. The service creates an `eb_kv`
key/value table with TTL support. `init` is a list of SQL statements run at
startup, so use idempotent statements such as `CREATE TABLE IF NOT EXISTS`.
Named queries declare `kind: read|write`, `sql`, and `params`; SQL placeholders
must be numbered (`?1` through `?n`) and bind in declared `params` order.
`query` runs through a read-only database handle.

### Limits

PostgreSQL, SQLite, and MongoDB bound result size by `maxRows` only; they do not
bound result bytes. SQLite named-query validation scans raw SQL for placeholders,
so avoid `?` and `?N` text inside string literals and comments.

MongoDB options are `uri`, `database`, `tls`, `connectTimeout`, `timeout`,
`maxRows`, and `queries`. Each named query declares `kind`, `collection`,
`operation`, `params`, and operation templates: `find` supports `filter`,
`projection`, `sort`, and `limit`; `insertOne` uses `document`; `updateOne`
uses `filter` and `update`; `deleteOne` uses `filter`. Only these single-document
operations are supported. `${name}` placeholders replace whole values only;
they cannot appear in document keys or as part of a larger string. Parameter
values with keys beginning with `$` or containing `.` are rejected.

```yaml
services:
  - name: orders
    type: sqlite
    options:
      path: /data/app.db
      queries:
        listOrders:
          kind: read
          sql: SELECT item FROM orders WHERE item = ?1
          params: [item]
        addOrder:
          kind: write
          sql: INSERT INTO orders (item) VALUES (?1)
          params: [item]
runners:
  - type: es5
    options: {path: /app/runner.js}
    services:
      orderRead: {ref: orders, operations: [query]}
      orderWrite: {ref: orders, operations: [exec]}
```

```js
const item = message.GetMetadata()["order.item"];
const rows = services.orderRead.query("listOrders", {item: item});
services.orderWrite.exec("addOrder", {item: item});
message.SetData(JSON.stringify(rows));
```

The ES5 runner exposes granted methods as `services.<alias>.get(key)` (returns
`null` when missing), `.set(key, value, ttlSeconds?)`, `.delete(key)`,
`.query(name, params?)` (returns an array of row objects), and
`.exec(name, params?)` (returns an object). An ungranted method is `undefined`.
Scripts pass configured query or command names and parameter objects; query
text and templates stay in service configuration. The ES5 runner is currently
the only runner that consumes services.

### Running the Bridge

With a configuration file:

```sh
export EB_CONFIG_FILE_PATH=/path/to/config.yaml
./bin/events-bridge
```

Or run directly with Go:

```sh
export EB_CONFIG_FILE_PATH=/path/to/config.yaml
go run ./src/main.go
```

### Log level

`LOG_LEVEL` selects the minimum level of the application logs: `debug`, `info` (default), `warn` or `error`, in any case. Another value stops startup. The level also applies to the application logs captured for the dashboard with `captureLogs`: set `debug` to capture debug records.

### Building a smaller container image

There is one image. It contains every connector plugin, the Docker CLI and `buildx`, and no language runtime. To reduce its size, build only the plugins your configurations use:

```sh
docker/build.sh --connectors http,nats,jsonata --tag events-bridge:small
```

- `--connectors` takes a comma-separated list. Include every connector `type` named in the configuration, including those under `afterReply`, `onFailure` and `services`, and the `source` type of each `function` runner (`git` or `filesystem`). A missing plugin makes the bridge fail at startup. Unknown names fail the build.
- The script builds for `linux/amd64` unless you pass `--platform`, for example `--platform linux/arm64`.

The option reduces image size on disk. A process opens only the plugins its configuration names, so it does not reduce its memory use.

### Example: HTTP source with local JWT keys

HTTP source JWT verification can use a local public JWKS file. Replace the modulus placeholder with the real public key modulus:

```yaml
source:
  type: "http"
  buffer: 100
  options:
    address: "0.0.0.0:8080"
    method: "POST"
    path: "/webhook"
    jwt:
      enabled: true
      jwksFile: "./jwks.json"
      issuer: "https://auth.example.com"
      audience: "events-bridge"
```

Omitted `jwt` options use their defaults in the HTTP, NATS and MQTT sources: the token is read from the `authorization` metadata key with the `Bearer ` prefix, the key set is refreshed every `1h`, clock skew is `60s`, RS and ES algorithms are allowed, and claims are added to metadata with the `eb-jwt-` prefix.

**Breaking change:** these sources previously added claims without a prefix when `claimPrefix` was omitted. For example, `sub` is now `eb-jwt-sub`. Set `claimPrefix: ""` to keep the old keys.

`jwks.json` contains public key members only, including a `kid`:

```json
{
  "keys": [{
    "kid": "events-bridge-2026",
    "kty": "RSA",
    "alg": "RS256",
    "use": "sig",
    "n": "base64url-encoded-modulus",
    "e": "AQAB"
  }]
}
```

### Example: HTTP to MQTT with Transformation

```yaml
# config.yaml
source:
  type: "http"
  buffer: 100
  options:
    address: "0.0.0.0:8080"
    method: "POST"
    path: "/api/events"

runners:
  - type: "jsonata"
    routines: 10
    options:
      expression: |
        {
          "temperature": $.temp * 1.8 + 32,
          "sensor_id": $.id,
          "timestamp": $.timestamp
        }

  # Extract routing fields while preserving the original payload.
  - type: jsonata
    options:
      metadata:
        topic: "'sensors/temperature'"
        kind: "$.temperature"

  - type: "mqtt"
    routines: 5
    options:
      address: "localhost:1883"
      topic: "sensors/temperature"
      topicFromMetadataKey: "topic"
      qos: 1
```

### Graceful Shutdown

The bridge handles `SIGINT` and `SIGTERM` signals for graceful shutdown:

```sh
# Send SIGTERM
kill -TERM <pid>

# Or use Ctrl+C for SIGINT
```

The bridge closes connectors during shutdown; see the [after-reply drain behavior](configuration.md#after-reply-runners) for runners that do not stop after cancellation. A bridge that manages functions also stops their containers, so give it more time than the 10 seconds that Docker waits by default: see [operating functions](#operating-functions).

## Operating functions

The [`function` runner](connectors/function.md) is managed by the bridge or by a `function-manager` container. The messages below are in the logs of the process that manages the functions.

| Log message | Meaning | Action |
|---|---|---|
| `function version active` | A version receives the calls. | none |
| `function version adopted` | A running container was taken over at start. | none |
| `function revision rejected; the active version does not change` | The build or the start failed. The output follows. | Fix the source and push. |
| `function revision failed again` | A retry failed, after 1, 5 or 15 minutes. | Fix the source and push. |
| `function deployment failed; retrying at the next poll` | The engine did not answer, or the source cannot be read. | Read the error. Check the engine, the repository address, branch and credentials, and that the source has no symbolic links and is within its limits. |
| `recover function; retrying at the next poll` | The engine did not answer at start. Nothing is deployed yet. | Check the engine socket and `--group-add`. |
| `function stopped; starting it again`, `function refuses connections; starting it again`, `function container is missing; starting it again` | A restart. | Read `last function log lines`. |
| `function restart failed` | The restart is tried again with a growing delay. | Read the error. |
| `removed a function that is no longer configured` | Clean-up after a configuration change. | none |

- **Function output** is not copied to these logs. Use `docker ps --filter label=events-bridge.function.name=<name>` and `docker logs`.
- **A hung function** that still accepts connections is not restarted. Its calls fail after `timeout`. Stop its container and the manager starts it again.
- **Recovery** needs no action: at start the manager adopts the running functions, or starts the image of the last active version without access to the repository.
- **Stop time:** a built-in manager stops all functions at the same time, within 20 seconds, and a pipeline has 30 seconds to close. Set `docker run --stop-timeout 60` or `stop_grace_period: 60s`.
- **Disk:** each function keeps its active and previous image. The socket volume keeps a clone of each repository branch. Base images and the build cache stay on the engine; Events Bridge never prunes the cache, because other projects share it. Check with `docker system df`, and let the garbage collection of the engine limit the cache.
- **Upgrades:** restarting the separate manager does not interrupt the functions.
- **Removal:** see [clean-up](connectors/function.md#clean-up).

## Security Features

Events Bridge includes multiple layers of security:

- **TLS/mTLS Support**: Encrypted connections for network protocols (HTTP, MQTT, NATS, Redis, PostgreSQL)
- **Authentication**: Token-based, certificate-based, and credential-based authentication
- **Input Validation**: Comprehensive sanitization and validation across all connectors
- **Secret Management**: Support for environment variables and external secret managers
- **Sandboxing**: Isolated execution environments for WASM and plugin-based code execution
- **Rate Limiting**: Protection against resource exhaustion and DoS attacks
- **Audit Logging**: Detailed logging of all operations for compliance and debugging

For detailed security information, see `context/SECURITY-SUMMARY.md`.

## Running multiple pipelines in one process

One process can supervise several named pipelines. This reduces duplicated
process overhead and gives all pipelines one shared dashboard and telemetry
configuration. Each pipeline still creates its own connectors and service
instances.

Pipelines run concurrently in the same process. They share its memory and CPU
resources, so a busy or leaking pipeline can affect the others. There is no
memory or CPU isolation; a fatal process crash, including an out-of-memory
failure, stops every pipeline. Separate processes provide stronger resource and
failure boundaries and can use separate configuration, credentials, and
dashboard storage.

The supervisor restarts a pipeline after a recovered panic, in the bridge or in
a connector goroutine, or after a fatal source error such as a failed listener
or a consumer loop that stops. It uses the configured restart limit and delay. A
source that ends normally is not restarted. A panic while processing an event is a
permanent event failure: the bridge attempts configured `onFailure`
destinations, or NAKs the event when no such destination is configured. It does
not retry that event or apply runner `onError: continue`. If a pipeline exceeds
its restart limit, the supervisor stops the process with exit code 1.

Restarting in-process has limits. The runtime cannot recover from out-of-memory
failure, stack overflow, concurrent writes to an unsafe map, or an unrecoverable
goroutine failure in a library. If closing a failed pipeline exceeds its
timeout, the supervisor can start a replacement while the old instance still
runs; the old instance may continue producing side effects and cause duplicates.
Events already read from a source may also remain unsettled, without ACK or NAK,
when the pipeline restarts. An abandoned instance can retain process-wide locks,
including filesystem publication locks, and block its replacement.

External Go connector plugins must be rebuilt against the current connector
interfaces before deployment. This includes the `Runner.Process` input change
and other changed `connectors` interfaces; Go `.so` plugins are not a stable
cross-version binary interface.

CoAP sources now fail during startup if they cannot open their configured
listener. During shutdown, gRPC sources wait up to 5 seconds for active requests
to finish, then cancel remaining calls. Dashboard databases use schema version
4; versions of Events Bridge that predate v4 cannot open a v4 dashboard database.

## Durable derived events

Set `broker.path` to a file on a persistent local volume. SQLite creates the
database with owner-only permissions (`0600`) and takes an exclusive lock; run
only one bridge process per file. Keep the database and its SQLite WAL together
on the same persistent volume. A process crash preserves committed events. With
the default `syncInterval: 200ms`, sudden host power loss can lose commits not
yet synced, up to 200 ms; `syncInterval: 0` syncs each commit.

Each subscriber queue is limited by `broker.maxPending` (default `10000`),
counting live and delayed events. When any subscriber queue is full, `emit`
waits up to `emit.options.timeout` (default `5s`). If space does not become
available, the runner fails and its normal `retry` and `onError` settings
apply. A subscriber consumes serially and can fall behind its producer; monitor
its pending and delayed counts.

After `internal.options.maxDeliveries` attempts (default `5`), an event moves
to that subscriber's dead queue. Dead events remain in the database until they
are requeued or deleted from the dashboard (see [configuration](configuration.md#local-operations-dashboard));
they do not count towards `maxPending`, and there is no automatic expiry. If an ACK or
NAK still fails after three settlement attempts, the claim remains held until
the service restarts. On restart, in-flight claims are made available again.

Enable metrics to watch `eventsbridge.event.emits` (`outcome=stored|failed`),
`eventsbridge.broker.queue.pending`, `.delayed`, and `.dead` (tagged by
pipeline and topic), plus `eventsbridge.broker.commit.errors` and
`eventsbridge.broker.checkpoint.failures`. Local metrics samples also include
successful broker commit counts; OpenTelemetry has no successful-commit
instrument. Queue gauges include claimed events in `pending`.

Measured on an Apple M2 with 1 KiB payloads and `syncInterval: 200ms`, closed
loop throughput was 3,400–4,400 events/s with one subscriber and 1,600–2,000
events/s with three subscribers on macOS. A container running Linux in a VM
measured higher rates. With `syncInterval: 0`, macOS measured 60–160 events/s.
Throughput depends on storage and consumer work; each subscriber still processes
serially.

### Broker database versions and upgrades

The broker database records its format version in SQLite `user_version`. The
current version is `1`. At startup the bridge:

- creates a new database with version 1;
- checks a database written before versions existed (version 0) and marks it as
  version 1, keeping all pending, delayed and dead events;
- stops with an error if the version is newer than it supports or if the tables
  have an unknown layout. The database and its `-wal` file are left unchanged;
- stops with an error if a `-wal` file holds data but its database file is
  missing or empty. Restore both files from the same backup.

Back up the database before an upgrade:

1. Stop the bridge and wait for it to exit.
2. Copy the file at `broker.path` and, if they exist, the files with the same
   name and the `-wal` or `-journal` suffix. After a crash, the `-wal` file can
   hold events that are not yet in the database file. The `-shm` file is not
   needed.
3. Start the new version.

Downgrades are not supported: a database upgraded by a newer version is never
converted back. To return to an older version, stop the bridge and restore all
files from the backup, removing a `-wal` or `-journal` file that is not part of
it. Events stored after the backup are lost, and events that the backup holds as
pending are delivered again even if they were processed later.

## Running several processes

Run one bridge process per flow. Before starting several replicas of the same flow, check that its source distributes events between them. Replicas share no state: deduplication keys, HTTP rate limits and buffered events are per process.

| Source | Replicas | Condition |
|---|---|---|
| `kafka` | Yes | Same `groupId`; replicas beyond the partition count stay idle. Without `groupId` each replica reads every event. |
| `nats` | Yes | Core NATS needs the same `queueGroup`; JetStream replicas share the bound pull `consumer`. |
| `redis` streams | Yes | Same `consumerGroup` and a different `consumerName` per replica. |
| `mqtt` | Yes | Same `consumerGroup` (shared subscription) and no identical `clientId`. |
| `pubsub` | Yes | Same `subscription`. |
| `http`, `grpc`, `coap` | Yes | Put a load balancer in front; each request reaches one replica. |
| `redis` channels, `pgsql`, `mongodb` | No | Every replica receives every notification. |
| `scheduler`, `git` | No | Every replica acts on the same schedule or commit. |

Sources not listed (`cli`, `filesystem`, `mcp`, `plugin`) have not been assessed for replicas.

Bridges with [`function` runners](connectors/function.md) on one Docker engine each need their own `owner` and `socketVolume`. A function has one container and one manager.

### Durability and fan-out through a broker

The buffer between a source and its runners is held in memory, so events from a source that cannot redeliver, such as HTTP, are lost if the process stops. To keep them, or to deliver one event to independent destinations, publish to a broker first and run one bridge per destination (for effects inside one instance, see [Durable derived events](#durable-derived-events)):

```
HTTP source -> NATS JetStream publish        (ingress bridge)
JetStream consumer A -> destination A        (bridge A)
JetStream consumer B -> destination B        (bridge B)
```

Each destination bridge has its own durable consumer, retries and `onFailure`. Delivery is at least once: destinations must tolerate duplicates.
