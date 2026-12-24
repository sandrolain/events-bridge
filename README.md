# Events Bridge

A flexible, plugin-based event streaming platform for integrating and transforming messages across different protocols and data sources.

## Overview

Events Bridge enables you to:

- **Consume** events from a source (HTTP, MQTT, NATS, Kafka, Redis, PostgreSQL, CoAP, Git, etc.)
- **Transform** messages through one or more runners (WASM, ES5, Expr, JSONLogic, GPT, ACP)
- **Publish** events to a target using the same variety of protocols

All through a simple YAML configuration file.

## Quick Start

```sh
# 1. Build the project
go build -o bin/events-bridge ./src

# 2. Create a simple configuration
cat > config.yaml << EOF
source:
  type: "http"
  buffer: 100
  options:
    address: "0.0.0.0:8080"
    method: "POST"
    path: "/webhook"

runners:
  - type: "http"
    routines: 5
    options:
      url: "http://localhost:9090/receive"
      method: "POST"
EOF

# 3. Run the bridge
export EB_CONFIG_FILE_PATH=config.yaml
./bin/events-bridge

# 4. Send a test message
curl -X POST http://localhost:8080/webhook \
  -H "Content-Type: application/json" \
  -d '{"message": "Hello Events Bridge!"}'
```

## Architecture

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

### gRPC Plugin Source Settlement

The gRPC plugin source streams messages with UUIDs and must reuse the same UUID when redelivering a logical message. The host settles each source message through a unary ACK or NAK RPC using that UUID, bounded by the configured plugin timeout. ACK includes the processed data, and reply metadata only when `Source.Reply` is enabled. Reply metadata is limited to keys that a runner adds or changes with the `reply.` prefix; the source receives them without the prefix. Metadata that came with the source message is never sent back. A runner sets `reply.status` (200 to 599, HTTP-like meaning: 2xx success, 4xx client error, 5xx server error) to choose the outcome. HTTP and CoAP sources map it to their own status codes; other sources ignore it. Plugin servers must make repeated identical dispositions idempotent and reject a conflicting disposition for the same UUID, returning RPC errors for failures.

This is a breaking protocol change: external plugin servers must implement the ACK/NAK handlers before deploying a host that uses them. If a final ACK fails, its outcome is uncertain; the host logs the error and does not send a follow-up NAK. Processing failures before final ACK continue to use NAK.

### gRPC Plugin Liveness

Managed gRPC plugins must report `STATUS_READY` before startup completes; the host retries status checks using the configured retry count and delay. After startup, the host checks status every `statusInterval` (3 seconds by default), which must be greater than zero. Each status RPC is bounded by the plugin `timeout` (5 seconds by default) and is canceled when the plugin is stopped.

Periodic RPC errors and any status other than `STATUS_READY` are logged, but do not stop or restart the plugin or the bridge. Monitoring continues at the next interval.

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
- With `onFailure`, a failed event reaches the destinations before settlement, and the source is ACKed only after every destination succeeds (see [On-failure destinations](#on-failure-destinations)). A crash, a failed ACK, or a redelivery after the destination accepted the record sends the event through the pipeline and the destination again. The destination's own durability sets how long the record is kept; the bridge keeps no copy.

### Optional OpenTelemetry metrics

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

The exporter reports `eventsbridge.runner.calls` and `eventsbridge.runner.duration` for actual `Process` calls, `eventsbridge.runner.in_flight` for active calls, `eventsbridge.runner.outcomes` for each visited stage, `eventsbridge.pipeline.duration` for admitted events, and `eventsbridge.settlement.outcomes` for terminal ACK/NAK/none records. Duration histograms use seconds and explicit upper bounds `0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10`; for example, 20 ms, 200 ms, and 2 s fall into separate `(10, 25] ms`, `(100, 250] ms`, and `(1, 2.5] s` buckets. Runner attributes are `runner_index` and `runner_type`; outcome and settlement attributes use fixed vocabularies, plus configured `source_type`. No event IDs, payloads, errors, URLs, or message metadata become metric attributes. Pipeline duration starts when an event leaves the source channel, ends after settlement and workspace cleanup, and excludes source buffering and events cancelled before admission or during drain. A nil settlement call result means only that the connector returned successfully; it does not prove broker durability or redelivery.

When metrics are enabled, shutdown closes the source first, then waits up to `shutdownTimeout` for messages still draining from its channel before shutting down the metrics provider. If that drain wait expires, `Close()` reports and logs the timeout and still shuts down the provider. The provider then receives its own full `shutdownTimeout` to export accumulated metrics, so these two waits can together use up to twice `shutdownTimeout` (in addition to connector close time).

The HTTP source stops accepting requests during `Close()`. Requests interrupted before enqueue or before a pipeline response is available return HTTP 503. A queued reply or ACK/NAK status remains available to the handler during shutdown. The source event channel closes after the server and admitted handlers finish, allowing the bridge to complete its final drain before metric export.

HTTP source webhook signatures can be verified with the optional `signature` block. See [`examples/webhook-signature`](examples/webhook-signature) for standard, GitHub, and Stripe configuration shapes. Secrets accept the existing `env:` and `file:` secret references. Standard uses base64 `whsec_` keys; GitHub and Stripe use text keys. Invalid signatures return HTTP 401 before the request enters the pipeline. GitHub requests can be replayed indefinitely; Stripe and standard requests can be replayed within the configured tolerance. The signature does not cover the HTTP method, path, or other headers.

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

Limits: keys are kept in memory, so they are lost at restart and not shared between instances. A source without NAK support does not send a rejected copy again. The GitHub delivery ID is not covered by the webhook signature, so it does not stop a replayed request. See [`examples/deduplication`](examples/deduplication).

### Optional OpenTelemetry traces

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

## Supported Connectors

### Sources & Targets

- **HTTP/HTTPS**: REST APIs and webhooks
- **MQTT**: IoT messaging protocol
- **NATS**: Cloud-native messaging system
- **Kafka**: Distributed event streaming
- **Redis**: Streams and Pub/Sub
- **PostgreSQL**: Database polling and LISTEN/NOTIFY
- **CoAP**: Constrained Application Protocol
- **Google Pub/Sub**: Cloud messaging
- **Git**: Repository monitoring
- **CLI**: Command-line input/output
- **Scheduler**: Cron-style in-memory event source
- **MCP**: Authenticated streamable HTTP tools backed by the event pipeline; see the [MCP source example](examples/mcp-source/README.md)

### Git source

The Git source checks for new commits immediately, then at `pollInterval`
(default `10s`). Set `pollInterval: 0s` to perform a single check and stop.
Cancellation or source shutdown interrupts polling and pending event sends.

Each payload entry describes a changed file relative to the commit's first
parent (including merge commits). Root commits include all their files.
Additions, modifications and deletions are included, and renames include both
old and new paths when they match the filter. Entries retain the keys `commit`,
`message`, `author`, `email`, `when` and `file`.

The optional `subdir` filters by repository-relative directory components.
For example, `apps/site` includes `apps/site/index.html` but excludes
`apps/site-old/index.html`. Leading/trailing slashes and `./` are normalized.
An empty value or `.` includes all paths. If no changed path matches, no event
is emitted, including when unrelated commits change other directories.

### Scheduler source

The scheduler emits one event per schedule tick. `schedule` is required; set
`withSeconds: true` to use six-field cron expressions. The timezone defaults to
UTC. Schedule timezone prefixes (`CRON_TZ=` and `TZ=`) are unsupported; use
`timezone` instead.

| Option | Default | Behaviour |
|---|---:|---|
| `schedule` | required | Cron expression for the single job |
| `withSeconds` | `false` | Parse a seconds field when true |
| `timezone` | `UTC` | IANA timezone used for the schedule |
| `overlap` | `skip` | `skip`, `concurrent`, or `queue` |
| `maxConcurrent` | `1` | Maximum in-flight events for `concurrent` |
| `runOnStart` | `false` | Emit once when the source starts |
| `runTimeout` | `5m` | Release an unsettled event's overlap slot after this duration |
| `payload` | empty | Event payload text |
| `metadata` | empty | User metadata copied onto each event |

The source adds `scheduler.expression`, `scheduler.scheduledAt`,
`scheduler.firedAt`, and `scheduler.sequence` metadata. Both time values are
the callback time (including when a queued tick is later emitted), not the
nominal cron instant. For `30 2 * * *` in `Europe/Rome`, the spring-forward
2:30 occurrence is skipped and the fall-back repeated hour fires once.

`skip` drops a tick while one event is in flight. `concurrent` admits up to
`maxConcurrent` in-flight events. `queue` retains one pending tick and emits it
after the current event settles; newer ticks replace that pending tick. A full
output channel drops a tick. A `buffer` of `0` is treated as `1`.

The source supports ACK and NAK settlement, but not replies. An ACK or NAK frees
the event's slot. A message discarded during shutdown draining or lost to a
runner panic is not settled; its slot is freed only when `runTimeout` expires.
State is held in memory, there is no catch-up after downtime, only one schedule
is supported per source, and operation assumes a single bridge instance.

### Runners

- **Git**: imports an allowlisted repository ref into the current event workspace
- **Docker**: runs a configured command with the current workspace bind-mounted at `/workspace`
- **HTTP**: can publish a workspace file as the request body
- **WASM**: WebAssembly modules for custom logic
- **ES5**: JavaScript transformation (Goja engine)
- **Expr**: Expression language for filtering and transformations
- **JSONLogic**: JSON-based logic rules
- **GPT**: OpenAI integration for AI-powered processing
- **ACP**: Agent Client Protocol runner using either a hardened container or a local process, with MCP-mediated event artifact access
- **Plugin**: Custom Go plugins
- **Template**: renders the payload or a metadata value from a [pongo2](https://github.com/flosch/pongo2) template

**Breaking change:** The `adk` runner was removed, and configurations that use `type: adk` no longer load. Use the `acp` runner as the agent runner; see the ACP example below.

**Breaking change:** The unused `batchSize` and `batchWait` options of the `gpt` runner were removed. Configurations that set them no longer load.

Workspace-using runners share one temporary filesystem for the event attempt. A source may contribute files, Git can import a configured snapshot, and Docker changes are visible to later runners, including additions, renames, and deletions. The bridge closes and removes the workspace after ACK or NAK. A runner error stops the event; an already completed HTTP publication remains at its destination.

HTTP source multipart file ingestion is opt-in with `acceptMultipartFiles: true`. Each uploaded file is copied into the workspace before the request is released, subject to the request body and workspace write limits. The HTTP parser sanitizes multipart filenames to relative basenames. Git runner references come from either configured metadata keys or JSON payload paths. A URI can use `?ref=main` or `?ref=<full-commit-hash>`; an omitted ref selects the remote default branch. The configured `allowedRepositories` list is checked before cloning. HTTP and HTTPS redirects are rejected to keep the effective repository within the allowlist. Git credentials come only from runner configuration and are never copied into `git.url` metadata.

The HTTP source copies typed request fields into the runner input. `requestHeaders` is the allowlist for headers exposed through that request view; repeated values and query parameters remain separate. `maxBodySize` (10 MiB), `maxHeaderSize` (64 KiB), and `maxResponseSize` (10 MiB) bound request and response data. `maxConcurrentRequests` (128) bounds admitted work and returns 503 when full. The timeout starts at request ingress and includes queueing and runner execution. Explicit HTTP replies can set a status, repeated headers, and binary body; legacy payload/metadata replies remain supported.

HTTP source ingress can be restricted with `source.options.routes`, a list of method/path rules using Go `net/http.ServeMux` path patterns. A request outside the allowlist is rejected before event creation (404 for an unknown path, 405 with `Allow` for a known path and disallowed method). These source rules control admission; `runners[].route.metadata` independently chooses which runner handles an admitted event. The older singular `method` and `path` options remain supported and cannot be combined with `routes`.

The `function` runner builds Go or TypeScript code from a nested Git or filesystem build-source provider, smoke-tests it, and activates immutable local releases. Git branches are polled for updates; filesystem sources are snapshotted only at Events Bridge startup/restart. Function invocations accept any event source and carry event ID, byte data, and metadata; HTTP method/path/query/allowlisted headers and an explicit response are optional transport fields. The events-bridge function frame (magic `EVBF`) uses a binary envelope (version, type, event ID bytes, metadata, HTTP fields, status, body length) followed by the bounded raw body; the envelope is defined in `sdk/evbf`. The response frame is read from file descriptor 3, so function stdout and stderr are never parsed as protocol data; with `options.captureOutput: true` they are recorded as logs for the invocation, limited to 64 KiB and 1000 lines per invocation, and redacted like other captured output. Functions are not supported on platforms without file descriptor 3 support, such as Windows. Function response data replaces the event data and response metadata merges into the event metadata. For HTTP events, the function must also return a valid status and may return repeated headers. Functions execute as the Events Bridge OS user. For a private Caddy reverse-proxy example with no Docker socket, see [examples/http-function](examples/http-function/README.md).

Git build sources accept `subdir` to snapshot a repository-relative directory at the build root. Empty or `.` selects the repository root; for example, `subdir: functions/example` exposes that directory's files directly to the function build. The directory must exist in the selected commit. Symlinks and submodules remain unsupported, and `maxFiles` and `maxBytes` apply to the selected subtree.

Git imports are merged under the configured destination. Existing files are retained unless `overwrite: true`; file-directory collisions remain errors. The runner records the imported URL and exact commit in `git.import.repository` and `git.import.commit`. Git checkouts live outside the mountable workspace and are removed after import.

The Docker runner takes an argument array and mounts the attempt workspace at `/workspace`. The Docker daemon must be able to access the bridge host path. Timeout, cancellation, command failure, and bridge cleanup remove the named container before workspace cleanup. Exit status and bounded logs are recorded in metadata, separate from the event payload.

The ACP runner creates an attempt-scoped virtual workspace for events from any source, including NATS, Kafka, HTTP, and gRPC. Git context is optional: when both configured repository and commit metadata are present, the workspace includes that exact commit snapshot and agent file changes are returned in `agent.patch` with a SHA-256 digest in `agent.patch_sha256`; the bridge does not apply the patch to the source repository. When no repository ID is present, the runner receives a temporary workspace; a Git source without a configured repository ID does not turn its commit hash into an invalid partial snapshot. A configured repository without its commit, an unconfigured repository, or a commit unavailable in the configured local repository fails explicitly.

```yaml
workspace:
  repositories:
    events: /srv/events-repository
  readPaths: ["."]
  writePaths: ["src"]
  maxSnapshotBytes: 134217728
  maxReadBytes: 1048576
  maxWriteBytes: 1048576
  maxPatchBytes: 1048576

source:
  type: git
  options:
    repositoryId: events
    path: /srv/events-repository
    remoteUrl: https://example.invalid/events.git
    branch: main

runners:
  - type: acp
    options:
      mode: docker
      prompt: Review the event and make the requested source changes.
      outputMode: explicit
      timeout: 10m
      maxOutputBytes: 1048576
```

The ACP runner supports `mode: docker` (default) and `mode: local`; both expose list/read/write and payload access through an attempt-scoped MCP HTTP endpoint. Snapshot files use `event://` URIs. The immutable source bytes are exposed read-only as `event-data://<attempt-id>/data`; the current pipeline payload is separate and mutable at `event-payload://<attempt-id>/data`. These schemes cannot collide with snapshot files named `data`, and neither payload artifact enters a Git patch. ACP reads and writes payload bytes as base64; if the agent writes a replacement, those bytes become the message data for subsequent runners and its text response is recorded in `agent.output`. If no replacement is written, the existing response-as-message-data behavior is preserved. Payload reads and writes use the configured `maxReadBytes` and `maxWriteBytes` limits. Events without payload still run; the agent can create one using `write_event_payload`. UTF-8 event data may also be included in the prompt as text, while non-UTF-8 bytes are not converted to text. Event artifact paths are not passed to the ACP client as host paths. Docker mode starts the official Copilot CLI container through the Docker CLI, with no workspace or Docker socket mount, a read-only root, a non-root identity, dropped capabilities, no-new-privileges, bounded memory/CPU/processes, and temporary writable storage. Local mode starts an ACP command directly as a child process with a fresh temporary working directory; it does not require Docker, but it runs with the host user's OS permissions and is not an OS sandbox. Its default Copilot arguments disable built-in filesystem and shell tools, disable built-in MCP servers, and allow the event-artifacts MCP server. Keep local mode for trusted agents and host environments. Docker mode's context is explicit when configured, otherwise it resolves the active Docker CLI context and fails if that daemon is unavailable. Docker mode allows normal container network egress; restrict Docker networking separately if provider-only egress is required.

For new ACP pipelines, set `outputMode: explicit`: only a `write_event_payload` call changes the pipeline payload, while the text response is stored in `agent.output`. The default `legacy` mode keeps existing response-as-payload behavior when no write occurs.

```yaml
# Git source → Git import → Docker → HTTP file publication
workspace:
  repositories:
    events: /srv/events-repository
  readPaths: ["."]
  writePaths: ["."]
  maxSnapshotBytes: 134217728
  maxReadBytes: 10485760
  maxWriteBytes: 10485760

source:
  type: git
  options:
    repositoryId: events
    path: /srv/events-repository
    remoteUrl: https://example.invalid/team/events.git
    branch: main

runners:
  - type: git
    options:
      referenceFrom: metadata
      repositoryPath: git.url
      refPath: git.commit
      allowedRepositories:
        - https://example.invalid/team/events.git
      destination: imported
      maxBytes: 134217728
  - type: docker
    options:
      image: alpine:3.23
      command: ["sh", "-c", "mkdir -p build && printf 'ok\\n' > build/report.txt"]
      timeout: 5m
      workingDir: /workspace
  - type: http
    options:
      method: POST
      url: https://publisher.example.invalid/events/report
      filePath: build/report.txt
      timeout: 30s
```

```yaml
# HTTP multipart upload → Docker → HTTP file publication
source:
  type: http
  options:
    address: 0.0.0.0:8080
    method: POST
    path: /build
    acceptMultipartFiles: true
    maxBodySize: 10485760
    maxHeaderSize: 65536
    maxResponseSize: 10485760
    maxConcurrentRequests: 128

runners:
  - type: docker
    options:
      image: alpine:3.23
      command: ["sh", "-c", "mkdir -p artifacts && cp input.txt artifacts/report.txt"]
      timeout: 5m
  - type: http
    options:
      method: POST
      url: https://publisher.example.invalid/events/report
      filePath: artifacts/report.txt
      timeout: 30s
```

The HTTP runner forwards message metadata as request headers, except credentials: `Authorization`, `Proxy-Authorization`, `Cookie`, `Set-Cookie`, `X-API-Key` and the API key, JWT token and signature header names configured on the source are not forwarded (names match case-insensitively). Set `forwardSensitiveMetadata: true` to forward them too. **Breaking change:** earlier releases forwarded them by default. Set `forwardMetadata` to an exact, case-sensitive list to forward only those metadata keys; an empty list disables metadata forwarding. Configured `headers` and trace propagation headers are unaffected. This option also applies when `filePath` supplies the request body.

```yaml
- type: acp
  options:
    dockerBinary: docker
    dockerContext: colima # optional; omit to use the active Docker CLI context
    image: ghcr.io/github/copilot-cli:1.0.117@sha256:b0c9fef096b841c0ed1ad121b8d389b09eaf1f7995b40b0383668f523cc09146
    githubToken: env:GITHUB_TOKEN
    prompt: Review the event and make the requested source changes.
    timeout: 10m
    maxOutputBytes: 1048576
```

Docker mode requires a running Docker-compatible engine and Docker CLI (Docker Desktop or Colima on macOS, Docker Engine on Linux). Colima containers reach the bridge through `host.lima.internal`; Docker Desktop and Linux use `host.docker.internal` (Linux maps it to the Docker host gateway). Docker mode requires `githubToken`; local mode can use the host Copilot login, or an optional configured `githubToken`. When configured, the token is resolved with the normal secret-reference syntax and passed as `GH_TOKEN` only to the per-attempt agent process; never place a literal token in checked-in configuration. The MCP endpoint is available only for the attempt lifetime and requires a random bearer token. ACP filesystem callbacks and terminal callbacks are disabled. The container is isolated from host files, but has unrestricted network egress in this feasibility configuration.

The `docker` runner (deploy jobs) accepts these isolation options:

- `dockerHost`: Docker daemon endpoint passed as `--host`, for example `tcp://docker-dind:2375`. Use a rootless Docker-in-Docker service so the bridge never mounts the host Docker socket.
- `allowedImages`: exact image names or `path.Match` patterns. Other images are rejected at startup.
- `owner`: label value (`events-bridge.owner`) on every container. Containers with the same owner on the same daemon are removed at startup, so each bridge instance needs its own owner.
- `mountDockerSocket` and `daemonSocket`: optionally mount a socket of the daemon host into the job as `/var/run/docker.sock`, for tools such as Testcontainers. `daemonSocket` is a path on the daemon host, not on the bridge host. Leave this off unless the job needs it.

Workspace paths containing commas or control characters are rejected, because they cannot be expressed safely in Docker `--mount` options.

For a local agent, configure its executable and optional ACP arguments. With Copilot CLI, the defaults are `copilot --acp --disable-builtin-mcps --deny-tool=read --deny-tool=write --deny-tool=shell --allow-tool=event-artifacts`; authenticate Copilot on the host beforehand. `command` may point to another ACP-compatible executable, and `args` replaces the defaults. This is process-level tool policy only: a local child process is not prevented by the OS from accessing files available to the host user. For a stronger filesystem boundary, use Docker mode.

```yaml
- type: acp
  options:
    mode: local
    command: copilot
    # Optional; when omitted, the restricted Copilot ACP arguments above are used.
    # args: [--acp, --disable-builtin-mcps, --deny-tool=read, --deny-tool=write, --deny-tool=shell, --allow-tool=event-artifacts]
    model: MAI Code 2 Flash
    prompt: Review the event and make the requested source changes.
    timeout: 10m
    maxOutputBytes: 1048576
```

## Configuration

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

`ifExpr` and `filterExpr` evaluate message metadata (for example, `metadata.path == "/webhook"`); they do not receive the JSON payload as `data`.

The JSONata runner can extract scalar values into metadata while keeping the payload unchanged. Configure `metadata` instead of `expression` or `path`; all expressions read the same incoming payload and `$metadata` snapshot when `exposeMetadata` is true. Undefined results are errors unless their keys appear in `optionalMetadata`; a missing or failed configured key is set to the empty string, masking source metadata. Conditions should test for the expected value (for example, `metadata.route == "orders"`) rather than checking that a blocked value is absent. Configured keys overwrite existing metadata, including source-provided and identity keys, so choose names carefully. With retry enabled, expressions that read a configured key through `$metadata` see `""` after a failed attempt. Null (including JSON `null`), objects, arrays, and values larger than `maxMetadataValueSize` (default 1024 bytes) fail permanently. Duplicate JSON object keys are accepted and the last value wins; integers above 2^53 may lose precision in JSONata. Metadata keys cannot be empty or begin with `eb.`, `eb-`, or `mcp.` (case-insensitive); these reserved prefixes do not cover a custom JWT `claimPrefix`.

```yaml
runners:
  - type: jsonata
    options:
      metadata:
        event_type: "$.type"
        source_id: "$metadata.sourceId"
        enabled: "true"
      optionalMetadata: [source_id]
      maxMetadataValueSize: 1024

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
- Credentials are removed from the failure record. The record drops the `Authorization`, `Proxy-Authorization` and `Cookie` headers, matched case-insensitively, from both its metadata and its source metadata. For an HTTP source it also drops the configured API key header (`auth.headerName`, when `auth.type` is `apikey`) and the JWT token metadata key (`jwt.tokenMetadataKey`, when JWT is enabled). Other sensitive headers, the payload and the error text are still stored. Normal pipeline runners are not affected.
- Each entry accepts `type`, `options`, `retry`, `services` and `captureLogs`. Keys are case-insensitive, as elsewhere in the configuration.
- Each entry is rejected if it sets `ifExpr`, `filterExpr`, `route`, `routines` or `onError`, or uses `type: pass`. These could skip or re-route the record, so a configured destination could drop it without notice. Any other key is an unknown key and is rejected.
- A complete example is in [`examples/on-failure/`](examples/on-failure/config.yaml).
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

The built-in `expr`, `jsonata` and `jsonlogic` runners mark two errors as permanent: input larger than their `maxInputSize`, and a payload that cannot be decoded as JSON. The `jsonschema` runner also marks invalid JSON or schema validation failures permanent in its default `fail` mode. Other runner errors, including expression evaluation errors, timeouts and connection failures, are transient. An external runner plugin built as a Go shared object against this version can return a permanent error, and the host recognises it. Classification in external gRPC plugins is not supported.

### JSON Schema validation

The `jsonschema` runner accepts exactly one `schema` (inline JSON) or `path`, and supports `onInvalid: fail` (default) or `mark`. Set `invalidStatus` with `mark` to request an HTTP-like reply status. `maxSchemaSize` defaults to 100000 bytes and `maxInputSize` to 1 MiB. In mark mode it overwrites `schema.valid` and `schema.error`; guard later runners with `ifExpr`. See `examples/schema-validation/` for dead-letter, drop and HTTP 4xx patterns. Dropping with `filterExpr` and replying 4xx cannot be combined.

Limits: `format` is not checked; only draft 2020-12 and draft-07 are supported; remote `$ref` is unsupported. Numbers in the schema are read as float64, so large integers and most decimals in keywords such as `maximum` or `const` are not exact, and `multipleOf` also compares the payload number as float64.

A payload is invalid, whatever the schema, when it is not one valid UTF-8 JSON value, repeats an object key, nests deeper than 100 levels, exceeds `maxInputSize`, or has a number longer than 100 characters or with an exponent beyond 1000. Unpaired `\u` surrogates are read as the replacement character.

The schema is trusted configuration. It is not checked against its meta-schema, so test it: a mistake such as an empty `type` can remove a constraint. Declare `$schema` only at the root. Validation cannot be interrupted once started, and recursive `anyOf` branches or `uniqueItems` on large arrays can be expensive; lower `maxInputSize` for such schemas.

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

### Template runner

The `template` runner renders text from the event with [pongo2](https://github.com/flosch/pongo2), whose syntax follows Django and Jinja.

```yaml
runners:
  - type: template
    options:
      template: "Order {{ data.id }} for {{ data.customer }} from {{ metadata.region }}"
```

| Option | Default | Meaning |
|---|---|---|
| `template` | | Inline template. Set exactly one of `template` and `path`. |
| `path` | | Template file, compiled at startup. |
| `inputFormat` | `json` | `json` exposes the decoded payload as `data`; `text` exposes it as a string. Invalid JSON fails the event permanently. |
| `metadataKey` | | Stores the output in this metadata key and leaves the payload unchanged. |
| `autoescape` | `false` | Escapes HTML in variables. Enable it for HTML output. |
| `maxSteps` | `100000` | Render step limit. |
| `maxOutputBytes` | `1048576` | Output size limit. |
| `maxValueBytes` | `65536` | Limit for each string or list the template creates. |

- `metadata` does not contain credential keys: `Authorization`, `Proxy-Authorization`, `Cookie`, `Set-Cookie`, `X-API-Key` and the names configured on the source. A credential header name configured only on a runner, such as the `jwt` runner, is not known and stays visible.
- With `path`, `include`, `extends` and `import` load regular files up to 1 MiB from the template's directory and its subdirectories. Inline templates cannot load files. `ssi` and method calls are not allowed.
- Output follows pongo2: booleans render as `True` and `False`, and decimals with six digits (use `floatformat`). Integers outside the 64-bit range are strings. Objects do not render as plain JSON; compose the fields.
- The limits do not bound the size of the incoming payload, and a render is not interrupted by cancellation. Templates are meant to be written by the operator; these rules are not a sandbox for untrusted authors.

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
      source:
        type: filesystem
        options:
          path: /app/books
      runtime: go
      releasePath: /data/functions
```

Route keys compare exact metadata strings. Standard metadata includes `source.type` (set by the bridge); sources may provide `event.type`. HTTP requests expose `http.method`, `http.path`, `http.query.<key>`, and allowlisted `http.header.<name>` values to the route matcher. Repeated query and header values are joined with commas, such as `public,featured`. `http.path` uses Go `net/http.ServeMux` patterns: `{name}` captures one segment and a final `{name...}` captures the remaining path. ServeMux's static-over-variable specificity applies; invalid or conflicting patterns fail startup. Captures are added to the selected runner's metadata as `route.params.<name>`.

The first routed runner evaluates all configured routes after earlier ordinary runners have run. A selected route runner is the final runner for that event; later runners are skipped. A route miss skips routed runners and lets ordinary runners continue in their configured order. If a path matches but its other metadata criteria do not, no less-specific path pattern is tried.

### Local operations dashboard

The optional dashboard serves its UI and read-only API on port `8081`. It records bounded local metrics in memory and keeps opted-in Docker execution history in SQLite. The dashboard listener defaults to `127.0.0.1:8081`; use a persistent local volume for `databasePath` when history must survive restarts.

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

Find complete configuration examples in the [`testers/config/`](testers/config/) directory:

- `http-wasm-http.yaml` - HTTP to HTTP with WASM transformation
- `nats-jlo-nats.yaml` - NATS to NATS with JSONLogic processing
- `kafka-jlo-kafka.yaml` - Kafka to Kafka with message filtering
- `mqtt-wasm-http.yaml` - MQTT to HTTP with WASM runner
- And many more...

### Offline configuration validation

Starting with the release that introduces it, `--validate` checks a configuration and exits without starting the bridge:

```sh
./bin/events-bridge --validate --config-file-path /path/to/config.yaml
```

The usual configuration environment variables and CLI options still apply. Exit code `0` means the configuration passed validation, and `1` means loading or validation failed. Validation requires connector plugin binaries built for the host, alongside the executable in `connectors/`. Opening these plugins executes their initialization (`init`) code. Validation checks configuration keys, option types, validation rules, expressions, routes, and service references. It does not establish connections or run connector constructor checks. It cannot verify source capabilities (for example, `afterReply` requires a reply-capable source), whether a runner supports service access, or whether a service supports the granted operations.

**Breaking change:** Unknown configuration keys are rejected at startup. Correct or remove unrecognized keys before upgrading. Changing a component type using an `EB_*` environment override retains its existing options, so options from the old type that the new type does not recognize are now rejected. Check the installed version before using `--validate`; an older binary ignores the flag and **starts the bridge**.

## Installation

### Build from source

```sh
go build -o events-bridge ./src
```

### Build with Task (recommended)

```sh
task build
```

This creates the main binary and all connector plugins in `bin/`.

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

The bridge closes connectors during shutdown; see the after-reply drain behavior above for runners that do not stop after cancellation.

## Security Features

Events Bridge includes multiple layers of security:

- **TLS/mTLS Support**: Encrypted connections for network protocols (HTTP, MQTT, NATS, Redis, PostgreSQL)
- **Authentication**: Token-based, certificate-based, and credential-based authentication
- **Input Validation**: Comprehensive sanitization and validation across all connectors
- **Secret Management**: Support for environment variables and external secret managers
- **Sandboxing**: Isolated execution environments for WASM and plugin-based code execution
- **Rate Limiting**: Protection against resource exhaustion and DoS attacks
- **Audit Logging**: Detailed logging of all operations for compliance and debugging

For detailed security information, see [`context/SECURITY-SUMMARY.md`](context/SECURITY-SUMMARY.md).

## Running several bridges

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

### Durability and fan-out through a broker

The buffer between a source and its runners is held in memory, so events from a source that cannot redeliver, such as HTTP, are lost if the process stops. To keep them, or to deliver one event to independent destinations, publish to a broker first and run one bridge per destination:

```
HTTP source -> NATS JetStream publish        (ingress bridge)
JetStream consumer A -> destination A        (bridge A)
JetStream consumer B -> destination B        (bridge B)
```

Each destination bridge has its own durable consumer, retries and `onFailure`. Delivery is at least once: destinations must tolerate duplicates.

## Development

### Requirements

- Go 1.27.5+
- Docker (for integration tests)
- Task (optional, for build automation)
- golangci-lint (for linting)

### Available Tasks

```sh
task                    # Run all checks (fmt, lint, vet, test)
task build              # Build binaries and plugins
task test               # Run all tests
task test-coverage      # Generate coverage report
task security-scan      # Run security analysis
task lint               # Run golangci-lint
```

### Development Workflow

1. Make changes to code
2. Run tests: `go test ./...` or `task test`
3. Ensure 80%+ coverage: `task test-coverage`
4. Run linter: `golangci-lint run ./src/...`
5. Update inline documentation
6. Update `context/changes.md` with changes
7. Commit using conventional commits format

### Project Structure

```text
src/
  ├── main.go           # Application entry point
  ├── config/           # Configuration loading and validation
  ├── connectors/       # Plugin system and connector interfaces
  ├── message/          # Message types and utilities
  ├── common/           # Shared utilities (encoding, expressions, etc.)
  └── utils/            # Plugin loader and helpers

testers/                # Integration testing tools
localtest/              # Docker compose environments
```

## Testing

After `task build`, validate all bridge configuration YAML files under `examples/` with `go test -count=1 -v ./testers/config`.

### HTTP and NATS pipeline E2E

Run `task test-e2e-events` to build the bridge with its HTTP, JSONata, and NATS plugins and exercise them through real local protocol clients. The suite uses a loopback HTTP receiver and an embedded NATS server. It covers HTTP transformation, filtering, malformed JSON, binary payloads, and replies. The NATS cases cover Core requests and one-way messages, disabled success replies, and JetStream ACK timing and redelivery after a rejected publication.

The task requires the project Go toolchain and a host that supports Go plugins. It uses no Docker daemon. Failed cases print the bridge log. Run it separately from the package tests and the workspace Compose suite.

### PostgreSQL pipeline E2E

Run `task test-e2e-postgresql` to exercise HTTP → JSONata → PostgreSQL with the real bridge and connector plugins. The suite starts an isolated PostgreSQL 17 container, sends two events with the same key, checks the transformed upsert and row count through SQL, then confirms malformed JSON leaves the row unchanged. It requires a Docker-compatible daemon and uses only its private table and container.

### Kafka pipeline E2E

Run `task test-e2e-kafka` to exercise Kafka → Kafka with the real bridge and connector plugins. The success case verifies the exact binary payload and key on a separate output topic, then checks the input consumer group's committed offset through the broker. The failure case sends malformed JSON, verifies the output topic stays empty and reads the group's offset without claiming redelivery. It starts an isolated Kafka container and requires a Docker-compatible daemon.

These service-specific tasks remain separate from `task test`, `task test-integration`, and `task test-e2e-events`; they are opt-in and are not project-wide delivery gates.

For CI, run `task test-e2e-events` in a separate Linux job without a Docker daemon. Run `task test-e2e-postgresql` and `task test-e2e-kafka` in separate opt-in jobs with a Docker-compatible daemon; keep them out of the default `task check` job.

### Workspace Docker Compose E2E

The opt-in workspace E2E suite builds Events Bridge and its Git, Docker, and HTTP plugins, starts a dedicated Gitea server and HTTP capture receiver, and runs the real HTTP source through the pipeline. It covers Git imports from payload and metadata, payload precedence over legacy metadata, repository allowlisting, multipart workspaces, executable replacement, handled and unhandled Docker errors, timeout, and an HTTP publication completed before a later runner fails.

Prerequisites: Go 1.27.5+, Task, Docker CLI with the Compose plugin, and a running Docker-compatible daemon. The daemon must be able to bind-mount paths under this repository into runner containers (Docker Desktop or Colima on macOS, Docker Engine on Linux). The suite requires the pinned images `gitea/gitea:1.24.6` and `alpine:3.24.4`; pull them before running:

```sh
docker pull gitea/gitea:1.24.6
docker pull alpine:3.24.4
task test-e2e-workspace
```

Run the same task as a separate Linux CI job after installing those prerequisites and pulling the two images. Keep it separate from `task test` and `task test-integration`; it is not an obligatory project gate. Preserve the job output and archive `context/tmp/workspace-e2e-*` on failure. Once the scenario matrix starts, the run writes `results.json`, bridge logs, Compose logs, generated configuration, fixtures, and workspace diagnostics under its unique evidence directory. `results.json` records per-scenario source status, captured bytes, workspace cleanup, Docker container identifiers, and assertion errors. The test removes its own Compose project, volume, network, and runner containers on normal completion and test failure.

If the test process is interrupted before its cleanup runs, use the project name and evidence directory printed at startup to remove only that run's Compose resources:

```sh
RUN_DIR=context/tmp/workspace-e2e-<run-id>
set -a
. "$RUN_DIR/compose.env"
set +a
docker compose --project-name "$COMPOSE_PROJECT_NAME" --env-file "$RUN_DIR/compose.env" \
  --file localtest/workspace-e2e/compose.yaml down --volumes --remove-orphans
```

The runner's bind mount must also be visible to the active daemon. Remote Docker daemons without access to the repository path are unsupported.

### Unit Tests

Run all unit tests:

```sh
# Generate the embedded dashboard assets before direct Go commands.
task dashboard-build
go test ./...
```

Run tests with coverage:

```sh
task dashboard-build
go test -cover ./...
```

Generate HTML coverage report:

```sh
task test-coverage
# Opens coverage.html in browser
```

### Integration Tests

Integration tests use **Testcontainers** to spin up real dependencies (Kafka, Redis, PostgreSQL, NATS, MQTT, etc.) in Docker containers.

```sh
# Ensure Docker is running
docker ps

# Run integration tests
go test ./src/connectors/... -tags=integration

# Exercise ACP stdio, the container-to-host MCP route, file policy, patch
# integrity, and container cleanup without calling a model provider
EVENTS_BRIDGE_DOCKER_E2E=1 go test -tags=integration -run TestACPContainerMCPWorkspaceEndToEnd -v ./src/connectors/acp
```

The ACP end-to-end test builds a deterministic fixture agent in a minimal scratch image. It uses the active Docker CLI context by default; set `EVENTS_BRIDGE_DOCKER_CONTEXT` to select one explicitly. The test requires a running Docker-compatible engine and does not use Copilot credentials or make model requests.

### Benchmark Tests

Benchmark tests are in separate `*_bench_test.go` files:

```sh
# Run all benchmarks
go test -bench=. ./...

# Run specific benchmark
go test -bench=BenchmarkMessageProcessing ./src/bridge
```

### Test Organization

```text
src/
├── bridge/
│   ├── bridge_test.go          # Unit tests
│   └── bridge_bench_test.go    # Benchmarks
├── connectors/
│   ├── http/
│   │   ├── http_test.go        # Unit tests
│   │   └── http_integration_test.go  # Integration tests
│   └── ...
└── testutil/                    # Shared test utilities
    ├── stub.go                  # Test stubs
    └── adapter.go               # Test adapters
```

## License

See the [LICENSE](LICENSE) file for details.
