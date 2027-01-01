# nats connector

NATS consumes subscriptions, request messages, or JetStream KV changes as a source; it publishes messages or writes KV values as a runner; and exposes a JetStream KV bucket as a service.

## Source

```yaml
source:
  type: nats
  options:
    address: nats://localhost:4222
    subject: events.>
```

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `address` | string | — | yes | NATS server URL. |
| `subject` | string | — | yes | Subject; `*` and `>` wildcards are supported. |
| `stream` | string | — | no | JetStream stream; used with `consumer` for durable consumption. |
| `consumer` | string | — | no | JetStream consumer name. |
| `queueGroup` | string | — | no | Queue group for standard subscription load balancing. |
| `mode` | string | `subscribe` | no | `subscribe`, `request`, or `kv-watch`. |
| `kvBucket` | string | — | for `kv-watch` | KV bucket to watch. |
| `kvKeys` | string[] | — | no | Specific keys to watch; empty watches all. |
| `username` | string | — | no | Username authentication. |
| `password` | string | — | no | Password paired with username. |
| `token` | string | — | no | Token authentication; takes precedence over username/password. |
| `nkeyFile` | string | — | no | NKey seed file; takes precedence over token and user/password. |
| `credentialsFile` | string | — | no | NATS credentials file; takes precedence over other authentication options. |
| `tls` | object | disabled | no | TLS settings below. |
| `maxReconnects` | integer | `60` | no | Reconnect attempts; `-1` means unlimited. After the last one, the pipeline restarts under its `restart` policy. |
| `reconnectWait` | duration | `10s` | no | Delay between reconnect attempts. |
| `name` | string | — | no | Client name. |
| `jwt` | object | disabled | no | Validate JWT from message metadata; nested keys below. |

## Runner

```yaml
runners:
  - type: nats
    options:
      address: nats://localhost:4222
      subject: processed
```

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `address` | string | — | yes | NATS server URL. |
| `subject` | string | — | yes | Publish subject. |
| `subjectFromMetadataKey` | string | — | no | Metadata key whose value overrides `subject`. |
| `mode` | string | `publish` | no | `publish`, `jetstream`, or `kv-set`. |
| `stream` | string | — | for `jetstream` | JetStream stream name. |
| `kvBucket` | string | — | for `kv-set` | KV bucket. |
| `kvKey` | string | — | for `kv-set` | Default key. |
| `kvKeyFromMetadataKey` | string | — | no | Metadata key overriding `kvKey`. |
| `timeout` | duration | `5s` | no | Publish operation timeout; must be positive. |
| `username` | string | — | no | Username authentication. |
| `password` | string | — | no | Password paired with username. |
| `token` | string | — | no | Token authentication. |
| `nkeyFile` | string | — | no | NKey seed file. |
| `credentialsFile` | string | — | no | NATS credentials file. |
| `tls` | object | disabled | no | TLS settings below. |
| `maxReconnects` | integer | `60` | no | Reconnect attempts; `-1` means unlimited. After the last one the connection is closed, the runner reports a fault, and the pipeline restarts under its `restart` policy. |
| `reconnectWait` | duration | `10s` | no | Delay between reconnect attempts. |
| `name` | string | — | no | Client name. |

## Service

```yaml
services:
  - type: nats
    options:
      address: nats://localhost:4222
      bucket: state
```

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `address` | string | — | yes | NATS server URL. |
| `username` | string | — | no | Username authentication. |
| `password` | string | — | no | Password paired with username. |
| `tls` | object | disabled | no | TLS settings below. |
| `bucket` | string | — | yes | JetStream KV bucket. |
| `timeout` | duration | `5s` | no | Timeout for opening and each KV operation; must be positive. |

### Nested TLS options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `tls.enabled` | boolean | `false` | when other `tls` options are set | Enable TLS. Other options without `true` stop startup. |
| `tls.certFile` | string | — | no | Client certificate PEM; requires `keyFile`. |
| `tls.keyFile` | string | — | no | Client private key PEM; requires `certFile`. |
| `tls.caCertFile` | string | — | no | CA PEM used to verify server. |
| `tls.clientAuth` | string | `NoClientCert` | no | Server-side client auth setting; accepted values are Go TLS client auth modes. |
| `tls.minVersion` | string | `1.2` | no | Minimum TLS version (`1.0`–`1.3`). |
| `tls.insecureSkipVerify` | boolean | `false` | no | Disable server certificate verification. |
| `tls.serverName` | string | — | no | Server name used for certificate verification. |

### Nested JWT options (source)

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `jwt.enabled` | boolean | `false` | when other `jwt` options are set | Enable token validation. Other options without `true` stop startup. |
| `jwt.tokenMetadataKey` | string | `authorization` | no | Input metadata key containing token. |
| `jwt.tokenPrefix` | string | `Bearer ` | no | Prefix removed before validation. |
| `jwt.jwksUrl` | URL | — | when enabled, unless file used | Remote JWKS endpoint. |
| `jwt.jwksFile` | string | — | when enabled, unless URL used | Local JWKS JSON path. |
| `jwt.jwksRefreshInterval` | duration | `1h` | no | JWKS refresh interval; positive. |
| `jwt.issuer` | string | — | when enabled | Required expected issuer. |
| `jwt.audience` | string | — | when enabled | Required expected audience. |
| `jwt.requiredClaims` | string[] | — | no | Claim names that must be present. |
| `jwt.claimPrefix` | string | `eb-jwt-` | no | Prefix for claim metadata keys. |
| `jwt.allowedAlgorithms` | string[] | RS256, RS384, RS512, ES256, ES384, ES512 | no | Allowed signing algorithms. |
| `jwt.clockSkew` | duration | `60s` | no | Time-claim tolerance; nonnegative. |

## Behavior

When a runner uses [`retry.maxElapsed`](../configuration.md#keep-events-while-a-destination-is-down), a JetStream source marks each fetched event as in progress until it is settled, at a third of the shortest acknowledgement wait of the consumer. This includes the events that wait behind the held one. Without `maxElapsed`, an event that takes longer than `AckWait` is delivered again.

Source payload is the message data. A JetStream source keeps fetching after a server restart; if its consumer was deleted, the pipeline restarts under its `restart` policy. Standard NATS metadata contains `subject` and eligible non-trace headers; trace context is read from headers. When JWT is enabled, subscription and request handlers reject unverified messages. JetStream messages with both `stream` and `consumer` support ACK/NAK; request mode supports ACK/NAK and replies. Request mode needs `source.reply: true` to send successful pipeline results to callers; a request ACK sends reply data when provided, and NAK sends a fixed JSON processing-error reply. KV watch metadata includes `key`, `bucket`, `revision`, `operation`, and, when available, `created`; KV watch entries have no ACK/NAK. Runner publish and JetStream modes forward message data and trace headers; KV-set stores the data under the configured key. Metadata key options select the destination subject/key.

## Security

Password, token, and source credential/NKey file path values support literal text, `env:NAME`, or `file:/absolute/path`; file references must be absolute. Runner credential/NKey paths are passed directly. TLS uses system roots unless `caCertFile` is supplied; `insecureSkipVerify` disables peer verification. JWT claims use `claimPrefix`.
