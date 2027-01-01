# Configuration

How to write and load a configuration.

Events Bridge uses a simple YAML configuration that defines the pipeline:

### Basic Configuration Structure

```yaml
source:
  type: "http"           # Source connector type
  buffer: 100            # Message buffer size
  options:               # Source-specific options
    address: "0.0.0.0:8080"
    method: "POST"
    path: "/webhook"

runners:                 # Optional transformation pipeline
  - type: "jsonata"      # Transform the JSON payload
    routines: 10         # Concurrent processing goroutines
    options:
      expression: |
        {
          "temperatureF": $.temperature * 1.8 + 32,
          "sensor_id": $.id
        }
  
  - type: "mqtt"         # Publish the transformed message
    routines: 5
    options:
      address: "localhost:1883"
      topic: "events/processed"
      topicFromMetadataKey: "topic"
      qos: 1
```

## Multiple supervised pipelines

Use `pipelines` when one process should run several independent source-to-runner
flows. Each entry requires a unique `name` containing lowercase letters,
numbers, `_` or `-`, and its own `source`. It can also define `runners`,
`afterReply`, `onFailure`, `deduplication`, `workspace`, and `restart`.
Top-level `source`, `runners`, `afterReply`, `onFailure`, `deduplication`, and
`workspace` cannot be combined with `pipelines`.

```yaml
restart:
  maxRestarts: 5
  window: 10m
  initialDelay: 1s
  maxDelay: 30s

pipelines:
  - name: orders
    source:
      type: scheduler
      options:
        schedule: "*/10 * * * * *"
        withSeconds: true
        payload: '{"kind":"order-check"}'
    runners:
      - type: pass
    restart:
      maxRestarts: 3

  - name: inventory
    source:
      type: scheduler
      options:
        schedule: "*/15 * * * * *"
        withSeconds: true
        payload: '{"kind":"inventory-check"}'
    runners:
      - type: pass
```

The restart defaults are 5 restarts in a rolling 10-minute window, with a
1-second initial delay doubled after each restart up to 30 seconds. Set
`restart.maxRestarts: 0` to disable restarts. Top-level `restart` supplies
defaults for all pipelines; a pipeline's `restart` overrides individual values.

`services`, `telemetry`, and `dashboard` stay at the top level and are shared.
Each pipeline gets its own instance of every configured service. Telemetry and
the dashboard each run once for the process and include all pipelines. The
single-pipeline configuration using top-level `source` and `runners` remains
supported without changes.

## Durable derived events

Use the core `emit` runner to store the current payload and metadata for every
pipeline subscribed to a topic with the core `internal` source. Both require the
`pipelines` form and a top-level `broker` block. Topics are static strings
matching `^[a-z0-9._-]+$`; each topic must have at least one producer and one
subscriber, and the pipeline subscription graph cannot contain a cycle. These
checks also run with `--validate`.

```yaml
broker:
  path: /var/lib/events-bridge/events.db
  syncInterval: 200ms
  maxPending: 10000

pipelines:
  - name: orders
    source: { type: http, options: { address: "0.0.0.0:8080", method: POST, path: /orders } }
    runners:
      - type: emit
        ifExpr: 'metadata.status == "paid"'
        options:
          topic: order.paid
          eventType: order.paid
          metadata: [orderId, status]
          timeout: 5s
  - name: notify
    source:
      type: internal
      options:
        topic: order.paid
        maxDeliveries: 5
        retryDelay: 1s
        maxRetryDelay: 1m
    runners:
      - type: http
        options: { url: "http://notify:8080/orders" }
```

| Key | Default | Meaning and validation |
|---|---|---|
| `broker.path` | required | SQLite database file. |
| `broker.syncInterval` | `200ms` | WAL checkpoint interval; `0` syncs each commit. Negative values are rejected. |
| `broker.maxPending` | `10000` | Maximum live and delayed events per subscriber queue. Zero selects the default; negative values are rejected. |
| `emit.options.topic` | required | Static topic matching `^[a-z0-9._-]+$`. |
| `emit.options.eventType` | topic | Value for `eb.event.type`. |
| `emit.options.metadata` | all eligible keys | If set, only listed, case-sensitive metadata keys are copied; an empty list copies none. |
| `emit.options.timeout` | `5s` | Maximum wait for a full subscriber queue. Zero fails without waiting; negative values are rejected. |
| `emit.options.delay` | `0` | Time before the event is delivered for the first time, for example `24h`. Negative values are rejected. |
| `emit.options.ttl` | `0` (never) | Time after which the event is discarded if it has not started, counted from the end of `delay`. Negative values are rejected. |
| `internal.options.topic` | required | Static topic matching `^[a-z0-9._-]+$`. |
| `internal.options.maxDeliveries` | `5` | Maximum delivery attempts before the event moves to the dead queue; must be at least `1`. |
| `internal.options.retryDelay` | `1s` | First NAK delay; must be greater than zero. It doubles on later NAKs. |
| `internal.options.maxRetryDelay` | `1m` | Retry delay cap; must be greater than zero and at least `retryDelay`. |

#### Delayed and expiring events

`delay` delivers an event later, for example to send a reminder or to check a result again. The delay is the same for all events of that `emit` runner and is not exact to the millisecond. A delayed event is stored at once, survives a restart, and is delivered immediately if the time passes while the bridge is stopped.

```yaml
- type: emit
  options:
    topic: order.reminder
    delay: 24h
    ttl: 2h
```

Delayed events count towards `broker.maxPending`. With long delays, raise it: 1000 events per hour with a delay of `24h` need 24000 places.

`ttl` avoids late actions, for example a notification sent hours after an outage. The expiry is checked before the first runner, so it also covers an event that waited behind another one. An expired event is acknowledged and discarded: it does not go to `onFailure` or to the dead queue. The log says `event expired`, and the pipeline outcome is `expired`.

- An event that has started continues through the remaining runners. Its runners are not retried after the expiry. A failure then goes to `onFailure` if configured; otherwise the event returns to the queue and is discarded at the next delivery.
- An event that is discarded cannot be recovered. Do not set `ttl` if every event matters.
- An event requeued by hand from the dead queue no longer expires.
- Expiry uses the system clock, and events derived from this one do not inherit it.

A runnable example is in [`examples/derived-events/`](../examples/derived-events/README.md).

`emit` is also allowed in `afterReply.runners` and `onFailure.runners`. Emission
commits independently of the main event's later outcome. The emitted payload is
a copy of the message data at the `emit` position. Metadata comes from that
position, subject to `options.metadata`; source-declared credential keys,
`http.*`, `reply.*`, and all incoming `eb.event.*` keys are excluded. The
envelope also carries W3C trace context separately. Request/response state,
reply state, route matches and workspace are not part of the runner input or
envelope.

The broker writes these lineage fields after the metadata copy:

| Metadata key | Value |
|---|---|
| `eb.event.id` | SHA-256 ID derived from parent ID, producer pipeline, stage, runner index and topic when the source ID is stable; otherwise a random ID. |
| `eb.event.type` | `eventType`, or the topic by default. |
| `eb.event.topic` | Topic. |
| `eb.event.time` | UTC emission time in RFC 3339 format. |
| `eb.event.expires` | UTC expiry in RFC 3339 format, only with `ttl`. |
| `eb.event.source` | Producing pipeline name. |
| `eb.event.parentId` | Parent message ID. |
| `eb.event.rootId` | First ID in the derived-event chain; for a source without an ID, starts with the derived event ID. |
| `eb.event.depth` | Derived-event hop count, starting at `1`. |

An `internal` consumer inherits root and depth only from the source envelope,
then writes fresh lineage fields. A client-selected stable ID such as HTTP
`X-Request-ID` can collide across distinct requests and produce the same derived
ID. Sources without stable IDs produce a new derived ID on redelivery. A secret
used as the source event ID is copied into `eb.event.parentId` and, for the
first derived event, `eb.event.rootId`. Only credential keys declared by a
source are removed; for example, only known JWT token metadata keys are
filtered. Configure source IDs accordingly and avoid putting secrets in them.

`internal` is a long-running source: a pipeline using it does not finish on its
own. It consumes serially per subscriber, and can lag behind producers. There
is no request/reply between pipelines and no delivery across bridge instances.

Environment overrides use the zero-based pipeline index, for example:

```sh
EB_PIPELINES__0__SOURCE__OPTIONS__PAYLOAD='{"kind":"urgent-order-check"}'
EB_PIPELINES__1__RESTART__MAXRESTARTS=0
```

An index must refer to an entry already present in `pipelines`; environment
variables cannot add or reorder pipelines. As with other config overrides,
nested keys use double underscores.

Generic runner policies can opt into bounded local retries and choose what the bridge does after a runner still fails:

```yaml
runners:
  - type: "http"
    retry:
      maxAttempts: 3       # Total calls, including the first; default: 1
      initialDelay: 100ms  # Exponential backoff with jitter
      maxDelay: 2s
    onError: redeliver     # Default; NAK the source message when supported
    options:
      url: "http://localhost:9090/receive"
```

Set `onError: continue` to record the runner failure and pass the event to the next configured runner. Such a failure is not routed to `onFailure`. Retry applies only to that runner's `Process` call; it does not retry workspace setup, filters, settlement, or the whole pipeline. Configure retries only when repeating the operation is safe or the destination enforces a stable idempotency key: an error can occur after a remote side effect has already completed. `redeliver` requests NAK through the source connector; actual redelivery depends on source support and its own policy.

A retry never starts after the request deadline of the event, for example the `timeout` of an `http` source.

#### Keep events while a destination is down

With a few attempts, an outage of the destination sends every event to `onFailure`, or back to the source. Set `retry.maxElapsed` to keep retrying the same event for a period instead:

```yaml
runners:
  - type: "http"
    retry:
      maxElapsed: 1h
      maxDelay: 30s
    options:
      url: "http://localhost:9090/receive"
      retryStatusCodes: ["408", "429", "500-599"]
```

While the event waits, the pipeline takes no new ones beyond `source.buffer` and `routines`, so the others stay in the source. After the destination recovers, they are delivered in turn. When the period ends, one last call is made, then `onError` and `onFailure` apply as usual.

- The period starts at the first call for the event. `maxAttempts` is optional here: if set, the first limit reached applies.
- Permanent errors are not retried. The `http` runner needs `retryStatusCodes`, so that a refused request does not stop the pipeline for the whole period. Statuses outside the list are permanent.
- An event that always fails with a temporary error blocks the following ones until the period ends. Use a period that the pipeline can afford.
- All runners of the pipeline wait, also those with another destination. Use separate pipelines to keep them independent.
- Stopping or restarting the pipeline releases the event without settling it. The period starts again if the source delivers it again.
- A runner that waits is visible in the log (`runner processing failed; retrying`) and in the `eventsbridge.runner.waiting` metric.

Startup and `--validate` refuse `maxElapsed` in these cases:

- the source has a caller that waits for the result: `http`, `coap`, `grpc`, `mcp`, and `nats` in `request` mode;
- the runner belongs to `afterReply` or `onFailure`, which have their own timeout;
- the runner is `http` without `retryStatusCodes`.

The source limits how long an event can wait:

| Source | While an event waits |
|---|---|
| `internal` | No limit. New events are refused when the queue reaches `broker.maxPending`. |
| `nats` with JetStream | The source tells the server that its events are in progress, so they are not delivered again. If the connection is lost for longer than the acknowledgement wait, they can be. |
| `kafka` with `groupId` | No limit for one event. |
| `redis` with `consumerGroup` | Another consumer of the group can take the event after its own `claimMinIdle`. |
| `pubsub` | The client library extends the deadline for 60 minutes. Keep `maxElapsed` below it. |
| `mqtt` | Not tested with long waits. |
| `scheduler` | Ticks follow the `overlap` policy, and `runTimeout` applies. |
| Sources without acknowledgement | Events that are already in memory are lost if the process stops. |

`ifExpr` and `filterExpr` evaluate message metadata (for example, `metadata.path == "/webhook"`); they do not receive the JSON payload as `data`.

The JSONata runner can extract scalar values into metadata while keeping the payload unchanged. Configure `metadata` instead of `expression` or `path`; all expressions read the same incoming payload and `$metadata` snapshot when `exposeMetadata` is true. Undefined results are errors unless their keys appear in `optionalMetadata`; a missing or failed configured key is set to the empty string, masking source metadata. Conditions should test for the expected value (for example, `metadata.route == "orders"`) rather than checking that a blocked value is absent. Configured keys overwrite existing metadata, including source-provided and identity keys, so choose names carefully. With retry enabled, expressions that read a configured key through `$metadata` see `""` after a failed attempt. Null (including JSON `null`), objects, arrays, and values larger than `maxMetadataValueBytes` (default 1024 bytes) fail permanently. Duplicate JSON object keys are accepted and the last value wins; integers above 2^53 may lose precision in JSONata. Metadata keys cannot be empty or begin with `eb.`, `eb-`, or `mcp.` (case-insensitive); these reserved prefixes do not cover a custom JWT `claimPrefix`.

```yaml
runners:
  - type: jsonata
    options:
      metadata:
        event_type: "$.type"
        source_id: "$metadata.sourceId"
        enabled: "true"
      optionalMetadata: [source_id]
      maxMetadataValueBytes: 1024

  - type: http
    options:
      url: "http://localhost:9090/events"
    ifExpr: 'metadata.event_type == "temperature"'
```

### After-reply runners

`afterReply` runs a separate sequence after the main pipeline completes and the source ACK succeeds. For example, return a transformed JSON response to an HTTP caller, then post a snapshot to another service:

```yaml
source:
  type: http
  reply: true
  buffer: 100
  options:
    address: "0.0.0.0:8080"
    method: POST
    path: /webhook
runners:
  - type: jsonata
    options:
      expression: '{"accepted": true, "request": $}'
afterReply:
  workers: 1
  queueSize: 100
  timeout: 30s
  drainTimeout: 10s
  runners:
    - type: http
      options:
        url: "http://localhost:9090/receive"
        method: POST
```

Omitted or zero values use the defaults shown; negative values are invalid. An empty runner list does nothing. Sources must advertise reply support: HTTP, CoAP, gRPC and the NATS Core request responder qualify; sources with no or unknown reply capability are rejected. `source.reply: true` sends the processed response but is not required for jobs to run. A successful ACK can enqueue a job even when the HTTP response is 4xx or 5xx. In this example, input `{"id":1}` makes the HTTP runner POST `{"accepted":true,"request":{"id":1}}` (the transformed current data). The job receives a snapshot of the ID, source and current data and metadata, source files, and HTTP request/response. It has no source settlement access. The original workspace is closed before enqueueing: workspace files created by main runners are not carried over, although a later runner can prepare its own workspace from the snapshot.

| Condition | After-reply behavior |
| --- | --- |
| Main runner fails without `onError: continue` or filters the message | No job is enqueued. |
| ACK or reply preparation fails, or the request context has expired | No job is enqueued. Snapshot preparation failure also prevents enqueueing. |
| Runner fails | The job stops and is `failed`; it cannot change the already completed ACK or request redelivery. |
| Runner fails with `onError: continue` | The failure is recorded and the next runner runs; the job can finish `succeeded`. |
| `filterExpr` is false | The job stops as `filtered`. A false `ifExpr` skips that runner. |
| Queue is full | The job is dropped without waiting or blocking the reply. `queueSize` counts waiting jobs, excluding jobs running on workers. |
| Job timeout | `timeout` starts when a worker begins the job, excluding queue wait. The job context is cancelled and later runners do not run; the outcome is `cancelled` when the runner returns. |
| Shutdown | The queue drains for `drainTimeout`, then running jobs are cancelled and queued jobs discarded. |
| Runner remains stuck after cancellation | The bridge waits up to another `drainTimeout`, reports an error and skips closing after-reply runners and shared services. Cancellation cannot forcibly stop the runner. |

Runners within a job execute in order. They support `retry`, `services`, `captureLogs`, `ifExpr`, `filterExpr`, and `onError`. With more than one worker, jobs can run and finish out of order. Once enqueued, a client disconnect does not cancel the job; cancellation before handoff can prevent enqueueing. `route` and nonzero `routines` are forbidden on after-reply runners; use `workers` for job concurrency. The queue is in memory and jobs are lost on a crash. For durable processing, publish to a broker in the main pipeline and use a separate consumer with suitable broker delivery guarantees.

Queue-full drops, snapshot preparation failures, runner failures, and shutdown discards are logged even without metrics, tracing, or the dashboard; not every dropped job has an individual log. When metrics are enabled, `eventsbridge.after_reply.outcomes` counts `succeeded`, `failed`, `filtered`, `dropped`, and `cancelled` jobs, and `eventsbridge.after_reply.queue.depth` tracks queued jobs. The local dashboard includes after-reply stages and outcomes in captured runs and exposes local queue and outcome metrics in its metrics API data; these metrics are not shown in the dashboard UI. With tracing enabled, executed jobs have an `after_reply` span linked to the source trace with an `after_reply.outcome` attribute; dropped jobs have no job span.

### On-failure destinations

`onFailure` sends events that fail in the main pipeline to destination runners, so the failed event is kept instead of only being NAKed. Without `onFailure`, a failed event is NAKed and nothing stores it.

```yaml
onFailure:
  timeout: 30s
  runners:
    - type: http
      options:
        url: "http://localhost:9090/failures"
        method: POST
      retry:
        maxAttempts: 3
        initialDelay: 200ms
        maxDelay: 1s
```

Configuration rules:

- `runners` is required and must list at least one runner. The list runs in order.
- `timeout` is a duration that bounds one failure delivery: all destination runners and their retries for that event. The clock starts after the event acquires the destination gate. Omitted or zero means `30s`. A negative value is rejected at startup and by `--validate`. It can also be set with `EB_ONFAILURE__TIMEOUT`. When it expires, the destination call is cancelled through its context, the source is NAKed, and the outcome is counted as `failed`. A success that a runner returns after the deadline still counts as delivered. A runner that ignores its context cannot be interrupted, and it keeps the gate until it returns.
- Credentials are removed from the failure record. The record drops the `Authorization`, `Proxy-Authorization` and `Cookie` headers, matched case-insensitively, from both its metadata and its source metadata. For an HTTP source it also drops the configured API key header (`auth.headerName`, when `auth.type` is `apikey`) and the JWT token metadata key (`jwt.tokenMetadataKey`, when JWT is enabled). For NATS and MQTT sources it also drops the JWT token metadata key when JWT is enabled. Other sensitive headers, the payload and the error text are still stored. Normal pipeline runners are not affected.
- Each entry accepts `type`, `options`, `retry`, `services` and `captureLogs`. Keys are case-insensitive, as elsewhere in the configuration.
- Each entry is rejected if it sets `ifExpr`, `filterExpr`, `route`, `routines` or `onError`, or uses `type: pass`. These could skip or re-route the record, so a configured destination could drop it without notice. Any other key is an unknown key and is rejected.
- A complete example is in [`examples/on-failure/`](../examples/on-failure/config.yaml).
- Destinations are loaded and checked like other runners: plugin options, the `services` grants, and tracing capability. Startup and `--validate` report each invalid entry by its index.

**When a failure reaches the destinations.** The main pipeline's failure handling decides this:

| Situation | Destinations run | Notes |
| --- | --- | --- |
| A main runner fails after its `retry` attempts | Yes | A runner timeout counts as a failure while the pipeline context is alive. |
| `route`, `ifExpr`, `filterExpr` evaluation or runner workspace setup fails | Yes | Same handling as a runner failure. |
| A runner fails with `onError: continue` | No | The failure is logged and the next runner runs. A later runner's failure is routed as usual. |
| The pipeline context or the message context is cancelled (shutdown, drain, or an expired request deadline) | No | Plain NAK. |
| Ingress rejects the message for metadata or payload size | No | Plain NAK. |
| An `afterReply` runner fails | No | Logged only. |
| An earlier destination fails | Later destinations do not run | The failure is settled as described below. |

**How the source is settled after a routed failure.** The source is ACKed only when every destination succeeded and the source reports known capabilities without reply support. In every other case it is NAKed.

| Outcome | Source settlement | Notes |
| --- | --- | --- |
| All destinations succeed; source has no reply support (for example Kafka, MQTT, Google Pub/Sub, NATS JetStream, Redis Streams with a consumer group, Scheduler) | ACK | The pipeline outcome stays `failed`. |
| All destinations succeed; source supports reply (HTTP, CoAP, gRPC, NATS Core request responder) | NAK | The waiting caller still receives the error response. The record has already been delivered. |
| All destinations succeed; source capabilities are unknown (plugin sources) | NAK | |
| A destination fails, the `timeout` expires, or the wait for the destination gate ends with the pipeline context | NAK | The source's own NAK behaviour applies: for example, Kafka blocks commits at that offset, and HTTP returns 500. |
| ACK or NAK itself returns an error | Logged | Recorded as a settlement failure. |

Each routed failure increments `eventsbridge.on_failure.outcomes` with `delivered` or `failed`. Destination runner calls appear in the runner metrics under indexes after the main and `afterReply` runners. Destination errors are logged as `failure destination failed`.

**Failure record.** A destination receives a new detached message. It is not the pipeline message, so it has no reply, HTTP response, workspace or source files.

| Field | Content |
| --- | --- |
| Message ID | The source message ID. |
| Payload | The source data as received, before any runner changed it. |
| Metadata | The source metadata as received, plus the `eb.error.*` fields. An `eb.error.*` field replaces a source key with the same name. Metadata added by runners is not copied. |
| `eb.error.runnerIndex` | Index of the failing main runner. |
| `eb.error.runnerType` | Type of the failing main runner. |
| `eb.error.class` | `permanent` or `transient`. |
| `eb.error.message` | The error text. It is valid UTF-8, at most 1024 bytes, and cut at a character boundary. |
| `eb.error.time` | UTC time the bridge recorded the failure, in RFC 3339 format. |

Destinations run with the pipeline's trace context, so their spans link to the pipeline span.

**Permanent errors.** `message.Permanent(err)` marks an error that a retry cannot fix, and `message.IsPermanent(err)` checks for it through `errors.As`. The marker keeps the wrapped error and its text. A permanent error ends the retry loop after its first attempt. It sets `eb.error.class` to `permanent`, but it does not change routing: the record still goes to the destinations. The `onError` setting still applies.

The built-in `jsonata` runner marks two errors as permanent: input larger than its `maxInputBytes`, and a payload that cannot be decoded as JSON. The `jsonschema` runner also marks invalid JSON or schema validation failures permanent in its default `fail` mode. The `http` runner marks refused requests permanent when `retryStatusCodes` is set. Other runner errors, including expression evaluation errors, timeouts and connection failures, are transient. An external runner plugin built as a Go shared object against this version can return a permanent error, and the host recognises it. Classification in external gRPC plugins is not supported.

### JSON Schema validation

The `jsonschema` runner accepts exactly one `schema` (inline JSON) or `path`, and supports `onInvalid: fail` (default) or `mark`. Set `invalidStatus` with `mark` to request an HTTP-like reply status. `maxSchemaBytes` defaults to 100000 bytes and `maxInputBytes` to 1 MiB. In mark mode it overwrites `schema.valid` and `schema.error`; guard later runners with `ifExpr`. See `examples/schema-validation/` for dead-letter, drop and HTTP 4xx patterns. Dropping with `filterExpr` and replying 4xx cannot be combined.

Limits: `format` is not checked; only draft 2020-12 and draft-07 are supported; remote `$ref` is unsupported. Numbers in the schema are read as float64, so large integers and most decimals in keywords such as `maximum` or `const` are not exact, and `multipleOf` also compares the payload number as float64.

A payload is invalid, whatever the schema, when it is not one valid UTF-8 JSON value, repeats an object key, nests deeper than 100 levels, exceeds `maxInputBytes`, or has a number longer than 100 characters or with an exponent beyond 1000. Unpaired `\u` surrogates are read as the replacement character.

The schema is trusted configuration. It is not checked against its meta-schema, so test it: a mistake such as an empty `type` can remove a constraint. Declare `$schema` only at the root. Validation cannot be interrupted once started, and recursive `anyOf` branches or `uniqueItems` on large arrays can be expensive; lower `maxInputBytes` for such schemas.

**Limits.**

- **Duplicates.** A destination that accepts a record and then a crash, a failed ACK, or a redelivery before the source settles the event leads to a second run of the pipeline and a second record. Destinations must tolerate repeats, as for any at-least-once path. The destination is not deduplicated.
- **Systematic faults drain into the destination.** Every failure is routed and ACKed once the destination accepts it. A bad expression, a wrong configuration, or a payload shape that every event fails on sends all events to the destination, and the source keeps draining. There is no rate limit, circuit breaker or durable buffer. Watch `eventsbridge.on_failure.outcomes`, and the destination's own size and error rate.
- **Payload fragments in error text.** `eb.error.message` is truncated to 1024 bytes but is not redacted. A runner error can quote part of its input, for example a decoder error or an expression error that names a value.
- **Metadata forwarding depends on the destination runner.** Verified in the code:
  - Sent with the message: Kafka (record headers), HTTP (request headers, plus configured headers), Google Pub/Sub (message attributes), CLI and WASM (in the encoded message, under the configured metadata key), Function (passed to the function), and Plugin (passed to the plugin's `Runner` call, so the plugin decides what to keep).
  - Stored as fields: MongoDB and PostgreSQL add metadata keys to the document or row unless a key of the same name already exists.
  - Not sent: NATS Core publish, JetStream publish and KV set (only W3C trace headers, or the value); Redis Pub/Sub and Redis Streams (the stream entry carries the data field and trace headers only); MQTT (metadata only resolves the topic); CoAP (only the content-format key is read). A destination that does not send metadata does not send the `eb.error.*` fields either, so the failure details are lost unless the payload or another field carries them.
- **Serialised calls.** Destination calls run one at a time across all failed events. Retry waits hold the gate, so a healthy slow or retrying destination queues later failures. If a call is still running 500ms after its delivery deadline, waiting and newly arriving failures NAK immediately until that call returns; the destination is never called concurrently.
- **`captureLogs` has no effect on destinations.** The dashboard does not create per-destination log capture for `onFailure` entries, and `options.captureOutput` on a Docker destination has no effect either. Destination logs still go to the normal logger.
- **Timeouts.** `onFailure.timeout` (default `30s`) bounds one delivery, counted from when the event gets its turn; the wait behind earlier events is not included, and a cancelled call gets 500ms more to return. If a runner ignores its context, the event is NAKed when the timeout expires while the call continues in the background; a success returned within 500ms after the timeout still counts as delivered. Destinations after the deadline are skipped. `Close` waits up to this timeout for an in-flight call, then skips closing onFailure runners and shared services and reports an error if the call remains active. Runners also apply their own timeouts, for example HTTP `timeout` (default `5s`), Kafka `writeTimeout` (default `10s`), and Pub/Sub `publishTimeout` (default `10s`). An expired request deadline skips destinations entirely and NAKs the event.
- **Rebuild external runner plugins.** `Runner.Process` takes `*message.RunnerInput`, so plugins built against an earlier version must be rebuilt. Only a plugin built against this version can return the permanent marker.
- Not provided: a durable buffer, deduplication, fan-out, replay, an attempt counter, or failures from `afterReply` runners.


### Runner routing

Add an optional declarative `route.metadata` map to select a terminal runner:

```yaml
runners:
  - type: function
    route:
      metadata:
        http.method: POST
        http.path: /api/books/{bookID}
        http.query.tags: public,featured
    options:
      name: books
      source:
        type: filesystem
        options:
          path: /app/books
```

Route keys compare exact metadata strings. Standard metadata includes `source.type` (set by the bridge); sources may provide `event.type`. HTTP requests expose `http.method`, `http.path`, `http.query.<key>`, and allowlisted `http.header.<name>` values to the route matcher. Repeated query and header values are joined with commas, such as `public,featured`. `http.path` uses Go `net/http.ServeMux` patterns: `{name}` captures one segment and a final `{name...}` captures the remaining path. ServeMux's static-over-variable specificity applies; invalid or conflicting patterns fail startup. Captures are added to the selected runner's metadata as `route.params.<name>`.

The first routed runner evaluates all configured routes after earlier ordinary runners have run. A selected route runner is the final runner for that event; later runners are skipped. A route miss skips routed runners and lets ordinary runners continue in their configured order. If a path matches but its other metadata criteria do not, no less-specific path pattern is tried.

### Local operations dashboard

The [compatibility policy](compatibility.md) does not cover the dashboard API and database: they can change in a minor version.

The optional dashboard serves its UI and API on port `8081`. The API is read-only unless `eventManagement` is enabled. It records bounded local metrics in memory and keeps opted-in Docker execution history in SQLite. The dashboard listener defaults to `127.0.0.1:8081`; use a persistent local volume for `databasePath` when history must survive restarts.

`GET /api/v1/runs` supports optional `outcome` (exact match, up to 32 characters), `q` (case-insensitive substring in repository URL or commit SHA, up to 200 characters; case-insensitive matching applies to ASCII characters only), and RFC3339 `since`/`until` bounds on run start time (`since` inclusive, `until` exclusive). Empty or invalid date bounds, dates outside the `UnixNano` range, and `q` values containing a NUL byte return `400`; empty `outcome` and `q` values are ignored. `total` reflects the filtered result set. `GET /api/v1/log-components/{id}/logs` accepts `after` or `before` to page retained records in ascending order; `before` returns records with smaller IDs and cannot be combined with `after`. Empty log pages are returned as `[]`. Component summaries include warning and error counts and the most recent error time when available; non-JSON and malformed JSON records contribute to the total count but not warning or error counts.

```yaml
dashboard:
  enabled: true
  address: "127.0.0.1:8081"
  databasePath: ./data/dashboard.sqlite
  retention: 720h
  maxStorageBytes: 1073741824
  maxOutputBytes: 10485760
  metricsWindow: 1h
  sampleInterval: 10s

runners:
  - type: docker
    options:
      image: alpine:3.24
      command: [sh, -c, "echo build started; echo build complete"]
      captureOutput: true # opt in to persisted stdout/stderr and run history
```

Set `source.captureLogs: true` or `runners[].captureLogs: true` to capture application `slog` records from individual components. Source trigger logs are correlated to a pipeline when their `event_id` matches the source message ID; runner logs are grouped by job and attempt. Startup and polling records without an event ID remain available in the component log view. Docker runners can separately set `options.captureOutput: true` to capture process stdout/stderr and create run history. All captured records are redacted before persistence and live delivery and bounded by `maxOutputBytes` and `maxStorageBytes`. Captured runs retain repository/commit metadata, attempts, terminal pipeline outcome and an HTTP runner's observed response outcome. Logs are replayable over SSE and bounded by `maxOutputBytes`; storage pressure removes the oldest completed runs. The dashboard does not expose runner controls or event payloads.

With a broker configured, the overview shows the pending, delayed and dead events of each queue, the stored and failed emits of the metrics window, and the commit and checkpoint errors since start.

The **Dead events** view lists the events of each dead queue with their metadata and payload size. With `dashboard.eventManagement: true` (default `false`, environment `EB_DASHBOARD__EVENTMANAGEMENT`) it can also requeue or delete them. A requeued event starts again with no delivery attempts, and is refused while the subscriber queue is full. Deletion is permanent. The dashboard has no authentication, so enable management only where everyone who can reach the port may change stored events. Changes are refused from another origin.

The dashboard answers only when the `Host` of the request is `localhost`, an IP address or a name in `dashboard.allowedHosts`; other requests get `403`. This stops a page of another site from reading the dashboard through DNS rebinding. Behind a reverse proxy, or when you open the dashboard by name, add that name without scheme and port:

```yaml
dashboard:
  allowedHosts: [bridge.example.com]
```

`EB_DASHBOARD__ALLOWEDHOSTS` accepts one name; use the file for more. `X-Forwarded-Host` is ignored. `/api/v1/health` answers under any name.

In Docker Compose, bind the dashboard to `0.0.0.0:8081` inside the container and publish it as `127.0.0.1:8081:8081` on the host. Do not publish that port on a public interface. The supplied Compose file uses this loopback mapping and persists the database in the `dashboard-data` volume. Set `enabled: false` to turn the service off.

### Configuration via Environment Variables

**Option 1**: Specify config file path

```sh
export EB_CONFIG_FILE_PATH=/path/to/config.yaml
./events-bridge
```

**Option 2**: Provide configuration content directly

```sh
export EB_CONFIG_CONTENT="$(cat config.yaml)"
export EB_CONFIG_FORMAT=yaml  # or json
./events-bridge
```

Supported configuration values can be overridden with the `EB_` prefix. There are no individual environment overrides for `afterReply` keys; supply them in the configuration file or content. Use double underscores to separate nested keys. Runner indexes are zero-based and must refer to an entry already present in `runners`; environment variables do not add or reorder runners:

```sh
export EB_RUNNERS__1__OPTIONS__SUBJECT=events.processed
```

This overrides `options.subject` on the second configured runner.

### Configuration Examples

Find complete configuration examples in the [`testers/config/`](../testers/config/) directory:

- `http-wasm-http.yaml` - HTTP to HTTP with WASM transformation
- `nats-jsonata-nats.yaml` - NATS to NATS with JSONata processing
- `kafka-jsonata-kafka.yaml` - Kafka to Kafka with JSONata processing
- `mqtt-wasm-http.yaml` - MQTT to HTTP with WASM runner
- And many more...

### Offline configuration validation

Starting with the release that introduces it, `--validate` checks a configuration and exits without starting the bridge:

```sh
./bin/events-bridge --validate --config-file-path /path/to/config.yaml
```

The usual configuration environment variables and CLI options still apply. Exit code `0` means the configuration passed validation, and `1` means loading or validation failed. Validation requires connector plugin binaries built for the host, alongside the executable in `connectors/`. Opening these plugins executes their initialization (`init`) code. Validation checks configuration keys, option types, validation rules, expressions, routes, and service references. It does not establish connections or run connector constructor checks. It cannot verify source capabilities (for example, `afterReply` requires a reply-capable source), whether a runner supports service access, or whether a service supports the granted operations.

A valid configuration can still be risky. `--validate` logs a `configuration warning` for each of these cases, and the exit code stays `0`:

| Case | Consequence |
|---|---|
| The source cannot deliver an event again, `onFailure` is not configured, and the first runner is not `emit` | An event that fails is lost. |
| The last runner has `onError: continue` | An event that it fails to process is acknowledged as successful and does not reach `onFailure`. |
| An `emit` runner has a `delay` so long that `broker.maxPending` is enough for less than one event per minute | The queue fills up and `emit` fails. |

The check is not complete: no warning does not mean that no event can be lost. For example, it does not know whether a runner can be retried safely.

**Breaking change:** Unknown configuration keys are rejected at startup. Correct or remove unrecognized keys before upgrading. Changing a component type using an `EB_*` environment override retains its existing options, so options from the old type that the new type does not recognize are now rejected. Check that the installed version supports `--validate` before using it; an older binary ignores the flag and **starts the bridge**.

### Version of an executable

`--version` prints the version, the commit and the Go version, then exits. It does not read the configuration or open connector plugins:

```sh
./bin/events-bridge --version
```

```text
events-bridge v1.2.3 (commit 0123456789abcdef0123456789abcdef01234567, go1.27.5)
```

The `starting events bridge` log entry contains the same values. `task build` and `docker/build.sh` take the version from the `VERSION` environment variable, or from `git describe`. The image labels `org.opencontainers.image.version` and `org.opencontainers.image.revision` hold the version and the commit. A plain `go build` reports the version `dev`. A commit that ends in `-dirty` was built with uncommitted changes, and `unknown` means that the build had no Git information. Earlier releases ignore `--version` and **start the bridge**.

## Reference

### Loading

File format comes from the `.yaml`, `.yml`, or `.json` extension. `--config-format` and `EB_CONFIG_FORMAT` select the parser for inline content only. `--config-file-path` and `--config-content` take precedence over `EB_CONFIG_FILE_PATH` and `EB_CONFIG_CONTENT`. Content wins over a file. Without either, `/etc/events-bridge/config.yaml` is read. `--validate` checks the configuration and exits without running. The command `events-bridge function-manager`, which must be the first argument, reads the same configuration and only manages the functions of its [`function` runners](connectors/function.md#built-in-and-separate-manager); `EB_FUNCTION_MANAGER=external` tells the bridge to leave them to it. Any other first argument that does not start with `-` is an error. Unknown keys outside `options` maps are rejected; built-in connector option decoding also rejects unknown keys inside `options`.

### Top-level keys

| Key | Content |
|---|---|
| `pipelines` | Optional list of named pipelines; each entry has its own source and runner stages. Cannot be combined with the single-pipeline keys below. |
| `broker` | `path` (required), `syncInterval` (`200ms`), `maxPending` (`10000`); required when `emit` or `internal` is configured. |
| `restart` | Restart policy defaults for supervised pipelines: `maxRestarts` (5), `window` (`10m`), `initialDelay` (`1s`), `maxDelay` (`30s`). |
| `source` | Required when `pipelines` is absent. The single source of the pipeline. |
| `runners` | Ordered runner list for the single-pipeline form. |
| `services` | Shared named service definitions; each pipeline creates its own instances. |
| `onFailure` | `runners` and `timeout` (default `30s`) for failed events. |
| `afterReply` | `runners`, `workers` (1), `queueSize` (100), `timeout` (`30s`), `drainTimeout` (`10s`). |
| `deduplication` | `metadata` (empty: source message ID), `ttl` (`24h`), `maxKeys` (100000). |
| `workspace` | `repositories`, `repositoryMetadataKey`, `commitMetadataKey`, `tempDir`, `readPaths`, `writePaths`, `maxSnapshotBytes`, `maxReadBytes`, `maxWriteBytes`, `maxPatchBytes`. |
| `telemetry` | `metrics` and `traces`; see [architecture](architecture.md). |
| `dashboard` | `enabled`, `eventManagement` (`false`), `allowedHosts` (empty), `address` (`127.0.0.1:8081`, loopback or unspecified), `databasePath` (`./data/dashboard.sqlite`), `retention` (`720h`), `maxStorageBytes` (1 GiB), `maxOutputBytes` (10 MiB), `metricsWindow` (`1h`), `sampleInterval` (`10s`). |

### Source keys

| Key | Meaning |
|---|---|
| `type` | Required. Connector name; `internal` consumes durable derived events from its configured topic. |
| `options` | Connector options; see [connectors](connectors/README.md). |
| `buffer` | Capacity of the source message channel. |
| `reply` | Defaults to `false`. Send the processed result back when the source supports replies. MCP requires `reply: true` and fails validation otherwise. |
| `captureLogs` | Capture the component logs for the dashboard. |
| `trustTraceContext` | Continue the incoming W3C trace context. |
| `internal` options | `topic` (required), `maxDeliveries` (`5`), `retryDelay` (`1s`), `maxRetryDelay` (`1m`). |

### Runner keys

| Key | Meaning |
|---|---|
| `type` | Connector name; `emit` stores a durable derived event on its configured topic. |
| `options` | Connector options. |
| `routines` | Concurrent workers, default 1. |
| `retry` | `maxAttempts` (1 to 10, includes the first), `initialDelay`, `maxDelay`, `maxElapsed`. Defaults are one attempt, a `100ms` initial delay, a `5s` cap when retries are enabled, and no `maxElapsed`. With `maxElapsed`, temporary errors are retried for that period and `maxAttempts` has no default: see [Keep events while a destination is down](#keep-events-while-a-destination-is-down). Permanent errors bypass retries. |
| `onError` | `redeliver` (default) or `continue`. |
| `ifExpr`, `filterExpr` | Conditions on metadata only; the payload is not available. `ifExpr` runs before the runner and can skip it. `filterExpr` runs after the runner and can stop the pipeline with successful settlement and no reply. |
| `route` | `metadata` values that select this runner. |
| `services` | Granted services: name to `ref` and `operations` (`get`, `set`, `delete`, `query`, `exec`). |
| `captureLogs` | Capture the component logs for the dashboard. |
| `emit` options | `topic` (required), `eventType` (topic), `metadata` (all eligible keys), `timeout` (`5s`), `delay` (`0`), `ttl` (`0`). |

### Secrets

Options described as secrets accept `env:NAME`, `file:/absolute/path` or a literal value. File content is trimmed. Each connector page lists the options that are resolved this way.

### TLS block

Used by the connectors that expose a `tls` option.

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Turns TLS on. A block with other settings and without `true` stops startup. |
| `certFile`, `keyFile` | | Server TLS requires both. Client TLS permits both omitted and requires them together when configured (PEM). |
| `caCertFile` | | CA certificate; system CAs for clients when empty. |
| `clientAuth` | `NoClientCert` | Server side client certificate mode (`RequestClientCert`, `RequireAnyClientCert`, `VerifyClientCertIfGiven`, `RequireAndVerifyClientCert`). |
| `minVersion` | `1.2` | `1.0` to `1.3`. |
| `insecureSkipVerify` | `false` | Disables certificate verification. For tests only. |
| `serverName` | | Expected server name. |

### JWT block

Used by sources with a `jwt` option.

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Turns validation on. A block with other settings and without `true` stops startup. |
| `jwksUrl`, `jwksFile` | | Key set; exactly one when enabled. |
| `jwksRefreshInterval` | `1h` | Refresh interval of the URL. |
| `issuer`, `audience` | | Required when enabled. |
| `tokenMetadataKey` | `authorization` | Metadata key holding the token. |
| `tokenPrefix` | `Bearer ` | Prefix removed from the value. |
| `requiredClaims` | | Claims that must be present. |
| `claimPrefix` | `eb-jwt-` | Prefix of claim metadata keys. |
| `allowedAlgorithms` | `RS256`, `RS384`, `RS512`, `ES256`, `ES384`, `ES512` | Accepted signing algorithms. |
| `clockSkew` | `60s` | Tolerance for time claims. |
