# Architecture

Pipeline model, settlement, delivery guarantees and observability.

The application follows a **Source → Runner(s) → ACK/reply** pipeline. A runner can publish to a destination; optional `afterReply` runners run after the ACK.

```mermaid
flowchart LR
    Start([Start]) --> LoadConfig[Load YAML Configuration]
    LoadConfig --> InitSource[Initialize Source Plugin]
    InitSource --> InitRunners{Runners<br/>Configured?}
    
    InitRunners -->|Yes| LoadRunners[Load Runner Plugins]
    InitRunners -->|No| ProduceMsg
    
    LoadRunners --> ProduceMsg[Source Produces Messages]
    ProduceMsg --> MsgBuffer[(Message Buffer)]
    
    MsgBuffer --> CheckRunners{Has<br/>Runners?}
    
    CheckRunners -->|No| ReplySource[ACK / reply to source]
    CheckRunners -->|Yes| EvalIf{Evaluate<br/>If Condition}
    
    EvalIf -->|False| NextRunner
    EvalIf -->|True| ProcessRunner[Process with Runner]
    
    ProcessRunner --> EvalFilter{Evaluate<br/>Filter}
    EvalFilter -->|Filtered Out| Ack1[Ack Message]
    EvalFilter -->|Pass| NextRunner{More<br/>Runners?}
    
    NextRunner -->|Yes| EvalIf
    NextRunner -->|No| ReplySource
    ReplySource --> AfterReply[Optional afterReply runners]
    AfterReply --> Done
    Ack1 --> Done
    
    Done{More<br/>Messages?}
    Done -->|Yes| MsgBuffer
    Done -->|No| Shutdown[Graceful Shutdown]
    Shutdown --> CloseAll[Close All Connectors]
    CloseAll --> End([End])
    
  style Start fill:#90EE90,color:#111
  style End fill:#FFB6C1,color:#111
  style MsgBuffer fill:#87CEEB,color:#111
  style ProcessRunner fill:#FFD700,color:#111
  style ReplySource fill:#DDA0DD,color:#111
```

- **Source**: Produces messages from a data source (connector plugins)
- **Runner** (optional): Transforms, filters, or enriches messages (can chain multiple runners)
- **Destination runner**: Publishes messages to a destination when configured

## Multiple supervised pipelines

When configuration contains `pipelines`, the supervisor creates one bridge for
each named pipeline and runs them concurrently. Each pipeline has its own source,
runners, deduplication state, workspace settings, and restart history. Services
are defined once but instantiated separately for each pipeline. The supervisor
starts one shared dashboard and observability stack for all pipelines.

The supervisor watches each bridge generation. A recovered panic, in the bridge
or in a connector goroutine, or a fatal source error cancels that generation, closes its bridge, waits using the restart backoff,
then constructs a replacement. The default policy permits 5 restarts within
10 minutes, starting at 1 second and doubling the delay to a 30-second cap. A
pipeline can override the policy or set `maxRestarts: 0` to disable restarts.
A source that cannot start again, for example because its server is still down,
uses the next restart. With the defaults a pipeline that depends on such a
restart survives an outage of about 30 seconds; raise `maxRestarts` for longer ones.
Exceeding the limit returns an error to the application, which exits with code
1. A fatal runtime failure that cannot be recovered in-process stops the whole
process.

The bridge settles a panicking event as a permanent failure. It sends the event
to configured `onFailure` destinations when present; otherwise it attempts a
source NAK. Runner `onError: continue` and per-runner retries do not resume a
pipeline after a panic.

Connector authors can embed `connectors.FaultGuard` and implement
`connectors.FaultAware` to report fatal faults from connector-owned goroutines.
The bridge uses that signal to cancel and restart the affected pipeline. A
connector that does not report a fault from its own goroutines cannot have that
failure supervised by the bridge.

### Durable derived events

The supervisor opens one SQLite broker before starting the pipelines and closes
it after the bridges. An `emit` runner snapshots the current payload and
eligible metadata, then publishes one copy to each `internal` subscriber of
that topic in a broker transaction. The runner returns after that commit; the
source event's ACK/NAK remains owned by its bridge and does not wait for
consumers. A later failure in the producing pipeline does not retract an event
already committed.

Each subscriber has an independent queue. The internal source claims one event
at a time, runs its pipeline, and ACKs only after successful processing. A NAK
moves the event to a delayed retry queue with exponential delay capped by
`maxRetryDelay`; after `maxDeliveries`, it moves to that subscriber's dead
queue. Dead events remain stored. Delivery is at least once: a consumer can
repeat an event after a crash, redelivery, or a failed settlement. The bridge's
deduplication store is in memory, so it does not suppress repeats after a
process restart. When a pipeline does not stop within the close timeout, the
supervisor releases its claims and starts a replacement, which can process an
event while the first attempt is still running. Consumers with external effects
must be idempotent.

The broker file and WAL preserve committed events across process crashes. On
restart, claims left in flight become available again and pipelines reuse the
same broker file. With the default `syncInterval: 200ms`, host power loss can
lose commits not yet synced, up to that interval; a process crash does not lose
committed events. Setting `syncInterval: 0` syncs each commit. Configure one
process per broker file; exclusive locking prevents a second process from
opening it. Topics connect pipelines only within that process. There is no
request/reply path or delivery between instances.

An `internal` source remains active while its pipeline runs, even when its
queue is empty, so that pipeline does not complete on its own. Each subscriber
consumes serially and may lag its producers. A full subscriber queue makes
`emit` wait up to its configured timeout and then return an error through the
normal runner retry and `onError` policy.

### Plugin-Based Architecture

Events Bridge uses a **dynamic plugin system** for connectors:

- **Connectors are compiled as Go plugins** (`.so` files) and loaded at runtime
- Each connector implements one or more interfaces, including `Source` and `Runner`
- Plugins are discovered automatically from the `bin/connectors/` directory
- Configuration is passed to plugins via the `options` map in YAML
- This architecture allows:
  - **Easy extensibility**: Add new protocols without recompiling the main binary
  - **Hot-swappable connectors**: Update plugins independently
  - **Clean separation**: Each protocol/service lives in its own module

### Function runner and manager

The [`function` runner](connectors/function.md) calls a function that runs in its own container, as an HTTP server on a Unix socket. It has two parts:

- the **runner** sends one `POST /` for each event and maps the response to the event;
- the **manager** (`src/functionmanager`) reads the build source, builds the image with the Docker CLI and `buildx`, starts the container and replaces or restarts it.

They share a named volume, mounted at `socketDir`. Each version of a function has its own directory there, and its container mounts only that directory. The link `<socketDir>/<name>/active` names the version that receives calls. The manager replaces the link by renaming a new one over it, so a call finds either the old version or the new one. The old version runs until the call timeout has passed. The runner and the manager exchange no other message.

```mermaid
flowchart LR
    Source[(Git repository or directory)] -->|snapshot| Manager
    Manager -->|build, run, stop| Engine[Docker engine]
    Engine --> Function[Function container]
    Manager -->|replaces the active link| Volume[(Socket volume)]
    Runner[function runner] -->|reads the active link| Volume
    Runner -->|HTTP on a Unix socket| Function
    Function -->|listens in its version directory| Volume
```

There are two forms. By default the manager runs inside the bridge, one for each `function` runner. With `EB_FUNCTION_MANAGER=external` the runners only call, and `events-bridge function-manager` runs the managers in another container with the same configuration. Then only that container needs the engine socket and the function secrets. It opens the function plugin and its build sources, and no source or other runner of the pipeline.

The manager keeps no database. It labels containers and images, holds a file lock for each function and saves the active revision and image in the volume, so that another manager can adopt the running functions.

### gRPC Plugin Source Settlement

The gRPC plugin source streams messages with UUIDs and must reuse the same UUID when redelivering a logical message. The host settles each source message through a unary ACK or NAK RPC using that UUID, bounded by the configured plugin timeout. ACK includes the processed data, and reply metadata only when `Source.Reply` is enabled. Reply metadata is limited to keys that a runner adds or changes with the `reply.` prefix; the source receives them without the prefix. Metadata that came with the source message is never sent back. A runner sets `reply.status` (200 to 599, HTTP-like meaning: 2xx success, 4xx client error, 5xx server error) to choose the outcome. HTTP and CoAP sources map it to their own status codes; other sources ignore it. Plugin servers must make repeated identical dispositions idempotent and reject a conflicting disposition for the same UUID, returning RPC errors for failures.

This is a breaking protocol change: external plugin servers must implement the ACK/NAK handlers before deploying a host that uses them. If a final ACK fails, its outcome is uncertain; the host logs the error and does not send a follow-up NAK. Processing failures before final ACK continue to use NAK.

### gRPC Plugin Liveness

Managed gRPC plugins must report `STATUS_READY` before startup completes; the host retries status checks using the configured retry count and delay. After startup, the host checks status every `statusInterval` (3 seconds by default), which must be greater than zero. Each status RPC is bounded by the plugin `timeout` (5 seconds by default) and is canceled when the plugin is stopped.

Periodic RPC errors and any status other than `STATUS_READY` are logged, but do not stop or restart the plugin or the bridge. Monitoring continues at the next interval. A failed source stream, including one lost because the plugin process died, is a fatal source error and restarts the pipeline with a new plugin process.

```mermaid
graph TB
    subgraph "Events Bridge Core"
        Main[Main Binary]
        Config[Configuration Loader]
        Bridge[Bridge Orchestrator]
        PluginLoader[Plugin Loader]
    end
    
    subgraph "Plugin System"
        SourceIface["Source Interface<br/>Produce() / Close()"]
        RunnerIface["Runner Interface<br/>Process() / Close()"]
        TargetIface["Destination Runner<br/>Process() / Close()"]
    end
    
    subgraph "Source Plugins"
        HTTP_S[HTTP.so]
        MQTT_S[MQTT.so]
        NATS_S[NATS.so]
        Kafka_S[Kafka.so]
        Others_S[...]
    end
    
    subgraph "Runner Plugins"
        WASM_R[WASM.so]
        ES5_R[ES5.so]
        Expr_R[Expr.so]
        GPT_R[GPT.so]
        Others_R[...]
    end
    
    subgraph "Target Plugins"
        HTTP_T[HTTP.so]
        MQTT_T[MQTT.so]
        Redis_T[Redis.so]
        PgSQL_T[PgSQL.so]
        Others_T[...]
    end
    
    Main --> Config
    Config --> Bridge
    Bridge --> PluginLoader
    
    PluginLoader -.->|loads| HTTP_S
    PluginLoader -.->|loads| MQTT_S
    PluginLoader -.->|loads| NATS_S
    PluginLoader -.->|loads| Kafka_S
    PluginLoader -.->|loads| Others_S
    
    PluginLoader -.->|loads| WASM_R
    PluginLoader -.->|loads| ES5_R
    PluginLoader -.->|loads| Expr_R
    PluginLoader -.->|loads| GPT_R
    PluginLoader -.->|loads| Others_R
    
    PluginLoader -.->|loads| HTTP_T
    PluginLoader -.->|loads| MQTT_T
    PluginLoader -.->|loads| Redis_T
    PluginLoader -.->|loads| PgSQL_T
    PluginLoader -.->|loads| Others_T
    
    HTTP_S -.->|implements| SourceIface
    MQTT_S -.->|implements| SourceIface
    NATS_S -.->|implements| SourceIface
    Kafka_S -.->|implements| SourceIface
    Others_S -.->|implements| SourceIface
    
    WASM_R -.->|implements| RunnerIface
    ES5_R -.->|implements| RunnerIface
    Expr_R -.->|implements| RunnerIface
    GPT_R -.->|implements| RunnerIface
    Others_R -.->|implements| RunnerIface
    
    HTTP_T -.->|implements| TargetIface
    MQTT_T -.->|implements| TargetIface
    Redis_T -.->|implements| TargetIface
    PgSQL_T -.->|implements| TargetIface
    Others_T -.->|implements| TargetIface
    
    Bridge --> SourceIface
    Bridge --> RunnerIface
    Bridge --> TargetIface
    
  style Main fill:#4A90E2,color:#fff
  style Bridge fill:#F5A623,color:#111
  style SourceIface fill:#7ED321,color:#111
  style RunnerIface fill:#BD10E0,color:#fff
  style TargetIface fill:#F8E71C,color:#111
```

**Plugin Interfaces:**

```go
// Source produces messages
type Source interface {
    Produce(buffer int) (<-chan *message.RunnerMessage, error)
    Close() error
}

// Runner transforms messages
type Runner interface {
    Process(context.Context, *message.RunnerInput) error
    Close() error
}

```

Sources produce messages; runners transform or publish them. `RunnerInput` exposes pipeline data and metadata but does not expose source ACK/NAK or the original source message. The bridge retains that message and owns its final disposition. A destination connector is configured as the final runner in the pipeline. Plugins export `NewSource` and/or `NewRunner` factory functions.

The `Source.Produce` signature is a breaking change for external source plugins: it now receives `context.Context` and a buffer size. The `Runner.Process` signature is also breaking: runners receive `context.Context` and `*message.RunnerInput`. Rebuild external plugins against the current connector interfaces. To participate in dashboard application-log capture, use `connectors.LoggerFromContext(ctx)`; source trigger records should include an `event_id` matching the emitted message `GetID()`. The bridge adds run, job and attempt context to runner loggers. Continue using the context for downstream operations and derive connector-specific timeouts from it.

### Source settlement capabilities

The optional `connectors.SettlementCapabilitiesProvider` reports separate `Ack`, `Nak`, and `Reply` booleans for a configured source. It does not change the `connectors.Source` interface. Startup warns when ACK/NAK is unsupported, when configured replies are unsupported, or when a source does not report its capabilities. An `afterReply` stage with runners requires known reply support and fails startup otherwise.

Capabilities describe the source operations reported to the bridge. Delivery and redelivery guarantees depend on the transport and its configuration. Kafka and Redis Streams consumer groups report ACK support only, although their NAK handling now preserves unacknowledged work for replay.

| Source or mode | ACK | NAK | Reply |
| --- | --- | --- | --- |
| HTTP, CoAP, gRPC | Yes | Yes | Yes |
| Google Pub/Sub | Yes | Yes | No |
| Kafka with `groupId` | Yes | No | No |
| MQTT | Yes | Yes | No |
| NATS JetStream (`subscribe` with `stream` and `consumer`) | Yes | Yes | No |
| Redis Streams with a consumer group | Yes | No | No |
| CLI, Git, Filesystem, MongoDB, PostgreSQL, Redis Pub/Sub, Redis Streams without a consumer group, Kafka without `groupId` | No | No | No |
| Scheduler | Yes | Yes | No |
| NATS Core request responder | Yes | Yes | Yes |
| NATS Core subscribe and KV-watch modes | No | No | No |
| Plugin source | Unknown; the remote plugin does not advertise capabilities | Unknown | Unknown |

#### Transport effects in initial source modes

| Source or mode | ACK effect | NAK effect |
| --- | --- | --- |
| HTTP | Completes the request with the explicit `HTTPResponse` when a runner sets one; otherwise returns the processed payload with HTTP 200, or 204 when it is empty. Request metadata is never copied into response headers | Returns HTTP 500 |
| Kafka with `groupId` | Commits through the latest consecutively ACKed event in partition delivery order | Blocks commits at and beyond the failed offset in that partition |
| Kafka without `groupId` | No consumer group offset to commit | No-op |
| Redis Streams with a consumer group | Sends `XACK` after successful processing | Leaves the entry pending for later reclaim |
| Redis Streams without a consumer group | No broker settlement | No broker settlement |
| MQTT | Explicitly acknowledges the broker for QoS 1/2 | Withholds broker acknowledgement for QoS 1/2; QoS 0 has no acknowledgement |
| NATS JetStream (`subscribe` with `stream` and `consumer`) | Sends ACK to JetStream | Sends NAK to JetStream; redelivery follows the configured consumer policy |
| NATS Core request responder | Sends the final application response when `source.reply` is enabled | Sends the generic processing-error response; this is not broker settlement |
| NATS Core subscribe and KV-watch | No broker settlement | No broker settlement |

Debug records capture one `runner_outcome` per configured stage after its `filterExpr` is evaluated; `filtered` ends the pipeline intentionally, while `skipped` means `ifExpr` bypassed that stage. `pipeline_outcome` records the terminal processing result separately. Settlement records use `settlement_operation` (`ack`, `nak`, or `none`), `settlement_capability` (`supported`, `unsupported`, `unknown`, or `not_applicable`), and `settlement_result` (`succeeded`, `failed`, or `not_attempted`). The settlement result reflects only the connector ACK/NAK call: reply preparation failures use `reply_preparation_error` and `not_attempted`; workspace close failures use `workspace_cleanup_error` and do not change a successful connector result. When a reply is requested, `reply_capability` is recorded separately. A `succeeded` result means the connector method returned nil; it does not prove that a broker durably stored the disposition or will redeliver a message. Runner timeouts are `failed` while the bridge context is active; `cancelled` means the bridge context ended. Cancellation before admission and while draining are separately reported with no settlement attempt.

### Delivery guarantees and timeouts

At-least-once delivery is supported by Google Pub/Sub, NATS JetStream consumers configured for redelivery, Redis Streams with a consumer group, Kafka with a consumer group, and MQTT messages received at QoS 1 or 2 with a persistent session. This depends on the broker retaining unacknowledged messages and its retention and redelivery policies. Exactly-once pipeline processing is not guaranteed. A message can run through the pipeline again after a crash, a failed settlement, or redelivery, so runners and targets must tolerate repeats.

Core NATS (including requests and KV watches), Redis Pub/Sub, Redis Streams without a consumer group, Kafka without a consumer group, MQTT QoS 0 or non-persistent sessions, MongoDB, PostgreSQL, Git, Filesystem, CLI, Scheduler, HTTP and CoAP provide no source-managed at-least-once processing guarantee. HTTP and CoAP callers can retry requests. External plugin delivery guarantees depend on the plugin implementation.

- **Redis Streams:** Set `consumerGroup` and `consumerName` to enable pending-entry recovery. The source reads its own pending entries at startup and periodically reclaims idle entries using `XAUTOCLAIM` (Redis 6.2 or later). `claimMinIdle` sets both the minimum pending idle time and reclaim interval (default `5m`, also used for zero; negative values are invalid). Set it longer than expected processing times to reduce reclaim of work still in progress on another consumer. Permanently failing entries are retried without limit while retained in the stream.
- **Kafka:** Set `startOffset: earliest` for a group without a committed offset; the default `latest` skips earlier messages. A NAK blocks commits at and beyond that offset for the partition, but processing continues. Uncommitted events can replay after a restart or rebalance, including later successfully processed events. A rebalance is detected only when a fetched offset goes backwards; a late ACK can move the group offset backward or forward. A permanently failing event requires operator action to resolve the failure or explicitly advance the consumer group's offset past it.
- **MQTT:** Automatic acknowledgements are disabled. The bridge explicitly acknowledges successful messages. Redelivery of unacknowledged QoS 1/2 messages on reconnect requires `cleanSession: false`, a fixed `clientId`, and a retained broker session. The client can drop an acknowledgement after a disconnect, even after reconnect; the message may be redelivered later or not at all. Unacknowledged messages occupy the broker's in-flight window and can stall delivery. JWT validation failures are acknowledged and discarded.

**Breaking behaviour change:** Redis Streams consumer groups now acknowledge after processing instead of enqueueing, Kafka no longer commits past failed or unfinished events in a consumer group, and MQTT uses manual broker acknowledgement. Failed events can now remain pending or replay, and can require operator intervention. Without `onFailure`, this is the whole failure path. With `onFailure`, a failure that reaches a destination is settled according to the destination outcome instead.

- A timeout does not undo work. An HTTP request that times out after its runner or target has already completed the side effect can still have changed the destination. The client receives an error, but the message may be processed again if the caller retries.
- Runners that cause external side effects should be idempotent. Use a stable business identifier in the payload and have the destination reject or ignore a repeated key. MQTT packet IDs are 16-bit and Kafka message keys need not uniquely identify events, so neither is a reliable deduplication key.
- `retry` in a runner repeats only that runner's `Process` call. Set it only when the destination enforces an idempotency key, because an error can occur after the side effect has completed. The same applies to `onFailure` destinations.
- Settlement success means the connector method returned without error. It does not prove that a broker stored the disposition or that it will redeliver a message. See the source settlement capabilities above.
- With `onFailure`, a failed event reaches the destinations before settlement, and the source is ACKed only after every destination succeeds (see [On-failure destinations](configuration.md#on-failure-destinations)). A crash, a failed ACK, or a redelivery after the destination accepted the record sends the event through the pipeline and the destination again. The destination's own durability sets how long the record is kept; the bridge keeps no copy.

### Optional OpenTelemetry metrics

The [compatibility policy](compatibility.md) does not cover metric names and attributes: they can change in a minor version.

Metrics are disabled by default. When enabled, the bridge exports OTLP/HTTP protobuf metrics to the configured endpoint or to `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` / `OTEL_EXPORTER_OTLP_ENDPOINT`. The application endpoint takes precedence. The generic environment endpoint receives `/v1/metrics`; the signal-specific endpoint is used as supplied. OpenTelemetry headers and certificate environment settings are honored by the exporter. Use HTTPS for remote collectors and HTTP only for local or trusted endpoints.

```yaml
telemetry:
  metrics:
    enabled: true
    endpoint: "http://localhost:4318/v1/metrics"
    serviceName: "events-bridge"
    exportInterval: "60s"
    exportTimeout: "10s"
    shutdownTimeout: "5s"
```

Unset values use those defaults. `exportTimeout` must be positive and no greater than `exportInterval`; `shutdownTimeout` must be positive. When disabled, the bridge does not initialize the OpenTelemetry SDK or export metrics, even if `OTEL_*` variables are set. `EB_TELEMETRY__METRICS__ENABLED`, `EB_TELEMETRY__METRICS__ENDPOINT`, `EB_TELEMETRY__METRICS__SERVICENAME`, `EB_TELEMETRY__METRICS__EXPORTINTERVAL`, `EB_TELEMETRY__METRICS__EXPORTTIMEOUT`, and `EB_TELEMETRY__METRICS__SHUTDOWNTIMEOUT` override file configuration. The application `endpoint` takes precedence over OTEL exporter endpoint variables.

The exporter reports `eventsbridge.runner.calls` and `eventsbridge.runner.duration` for actual `Process` calls, `eventsbridge.runner.in_flight` for active calls, `eventsbridge.runner.waiting` for events that wait to be retried, `eventsbridge.runner.outcomes` for each visited stage, `eventsbridge.pipeline.duration` for admitted events, and `eventsbridge.settlement.outcomes` for terminal ACK/NAK/none records. Duration histograms use seconds and explicit upper bounds `0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10`; for example, 20 ms, 200 ms, and 2 s fall into separate `(10, 25] ms`, `(100, 250] ms`, and `(1, 2.5] s` buckets. Runner attributes are `runner_index` and `runner_type`; outcome and settlement attributes use fixed vocabularies, plus configured `source_type`. No event IDs, payloads, errors, URLs, or message metadata become metric attributes. Pipeline duration starts when an event leaves the source channel, ends after settlement and workspace cleanup, and excludes source buffering and events cancelled before admission or during drain. A nil settlement call result means only that the connector returned successfully; it does not prove broker durability or redelivery.

For named pipelines, metrics and spans carry a `pipeline.name` attribute; a single unnamed pipeline adds none. The supervisor also reports `eventsbridge.pipeline.restarts`, a restart counter, and `eventsbridge.pipeline.state`, which is 1 for the current `state` attribute of each pipeline (`running`, `restarting`, `completed` or `failed`).

When metrics are enabled, shutdown closes the source first, then waits up to `shutdownTimeout` for messages still draining from its channel before shutting down the metrics provider. If that drain wait expires, `Close()` reports and logs the timeout and still shuts down the provider. The provider then receives its own full `shutdownTimeout` to export accumulated metrics, so these two waits can together use up to twice `shutdownTimeout` (in addition to connector close time).

The HTTP source stops accepting requests during `Close()`. Requests interrupted before enqueue or before a pipeline response is available return HTTP 503. A queued reply or ACK/NAK status remains available to the handler during shutdown. The source event channel closes after the server and admitted handlers finish, allowing the bridge to complete its final drain before metric export.

HTTP source webhook signatures can be verified with the optional `signature` block. See [`examples/webhook-signature`](../examples/webhook-signature) for standard, GitHub, and Stripe configuration shapes. Secrets accept the existing `env:` and `file:` secret references. Standard uses base64 `whsec_` keys; GitHub and Stripe use text keys. Invalid signatures return HTTP 401 before the request enters the pipeline. GitHub requests can be replayed indefinitely; Stripe and standard requests can be replayed within the configured tolerance. The signature does not cover the HTTP method, path, or other headers.

HTTP source authentication credentials (`auth.username`, `auth.password`, and each `auth.tokens` entry) resolve `env:NAME` and `file:/absolute/path` once when the source is created. Other values are literal credentials. A configured reference that resolves to an empty value fails source construction; empty tokens never authenticate. Literal credentials beginning with `env:` or `file:` are now treated as secret references.

### Event deduplication

The optional `deduplication` block skips events that were already processed:

```yaml
deduplication:
  metadata: webhook-id # optional; the source message ID is used when omitted
  ttl: 24h             # default
  maxKeys: 100000      # default
```

A key is claimed before the first runner. It is remembered for `ttl` once the event is completed, filtered or delivered to `onFailure`, and released when the event fails, so a redelivery is processed. A copy of a processed event is acknowledged without running; a copy of an event still in progress, or a new event while the store is full, is rejected. An event without a key is processed normally.

The source message ID is accepted only for NATS (`Nats-Msg-Id`, or key and revision for KV), Redis Streams, Pub/Sub, gRPC, external plugin, Git, MongoDB and HTTP (`X-Request-ID`) sources. Other sources must name a `metadata` entry, or the bridge does not start.

Metadata names are case-sensitive (HTTP headers are lowercase); a name that matches nothing disables deduplication for every event, with a warning each time. A NATS message without `Nats-Msg-Id` is never deduplicated. Use a metadata key for HTTP if callers reuse `X-Request-ID` to correlate distinct requests, and for Git if branches can be rewound. A skipped NATS request receives no reply. Rejecting a copy of an event in progress counts against a JetStream consumer's `MaxDeliver`. An external plugin source must keep its event ID stable across deliveries.

Limits: keys are kept in memory, so they are lost at restart and not shared between instances. A source without NAK support does not send a rejected copy again. The GitHub delivery ID is not covered by the webhook signature, so it does not stop a replayed request. See [`examples/deduplication`](../examples/deduplication).

### Optional OpenTelemetry traces

The [compatibility policy](compatibility.md) does not cover span names and attributes: they can change in a minor version.

Tracing is disabled by default. When enabled, the bridge exports OTLP traces over HTTP or gRPC, creates a pipeline span and a child span for each runner attempt, and propagates only W3C `traceparent` and `tracestate`. Baggage, payloads, business IDs, and arbitrary message metadata are not added to spans or propagated as trace context.

```yaml
telemetry:
  traces:
    enabled: true
    protocol: http # http or grpc
    endpoint: "http://localhost:4318/v1/traces"
    serviceName: "events-bridge"
    samplingRatio: 1.0
    shutdownTimeout: "5s"
source:
  trustTraceContext: false
```

The protocol defaults to HTTP. `samplingRatio` defaults to `1.0` and accepts values from `0.0` through `1.0`. HTTP endpoints accept a full URL; a root URL is normalized to `/v1/traces`. gRPC endpoints use `host:port`. If omitted, the exporter uses the standard `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` or `OTEL_EXPORTER_OTLP_ENDPOINT` settings. `EB_TELEMETRY__TRACES__ENABLED`, `__PROTOCOL`, `__ENDPOINT`, `__SERVICENAME`, `__SAMPLINGRATIO`, and `__SHUTDOWNTIMEOUT` override trace settings; `EB_SOURCE__TRUSTTRACECONTEXT` overrides the source trust flag. `trustTraceContext` defaults to false: untrusted incoming sampled flags are ignored and the configured local sampling ratio is applied. Enable it only for sources whose trace headers are controlled by a trusted caller. Missing or malformed context starts a local root trace and never rejects the event.

W3C propagation support by transport:

| Connector and mode | Source extraction | Runner injection | Carrier |
| --- | --- | --- | --- |
| HTTP | Yes | Yes | `traceparent` and `tracestate` HTTP headers |
| Kafka | Yes | Yes | Kafka record headers |
| NATS Core and JetStream | Yes | Yes | NATS headers |
| Google Pub/Sub | Yes | Yes | Message attributes |
| Redis Streams | Yes | Yes | Reserved stream fields `traceparent` and `tracestate` |
| gRPC source | Yes | N/A | `EventMessage.traceparent` and `EventMessage.tracestate` fields |
| Plugin source and runner | Yes | Yes | Plugin message trace fields |
| Other connectors and modes, including NATS KV, Redis Pub/Sub, and MQTT | No | No | No suitable carrier is currently implemented |

Unsupported boundaries continue processing, start a local root where needed, and log that propagation is unsupported. Trace fields use separate transport fields and are filtered out of source business metadata. Plugin protocol fields changed; external plugins must be updated and rebuilt to preserve cross-process context. Trace shutdown uses its own `shutdownTimeout`, independent of metrics shutdown.

NATS source `mode: request` is an inbound responder, not an outbound requester. It processes messages from the configured subject and sends the final runner output to the original NATS `Reply` subject only when `source.reply` is enabled. Processing failures return `{"error":"request processing failed"}` without internal details. Messages without a `Reply` subject are processed one-way. These are application-level responses; Core NATS does not provide broker ACK/NAK, durable settlement, or redelivery.
