# redis connector

Redis consumes Pub/Sub channels or Streams as a source, publishes to channels or appends to Streams as a runner, and provides a Redis key-value service.

## Source

```yaml
source:
  type: redis
  options:
    address: localhost:6379
    channel: events
```

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `address` | string | — | yes | Redis host and port. |
| `username` | string | — | no | Redis ACL username. |
| `password` | string | — | no | Redis password. |
| `db` | integer | `0` | no | Database index 0–15. |
| `tls` | object | disabled | no | Shared TLS options below. |
| `channel` | string | — | one source mode | Pub/Sub channel. |
| `stream` | string | — | one source mode | Redis Stream name. |
| `consumerGroup` | string | — | together with `consumerName` | Stream consumer group. |
| `consumerName` | string | — | together with `consumerGroup` | Stream consumer name. |
| `streamDataKey` | string | `data` | no | Stream field used as message data. |
| `lastID` | string | `$` | no | YAML validation accepts only `0`, `$`, `>`, `+`, or `-`. Explicit timestamp-sequence IDs are rejected before constructor validation. Consumer-group mode always uses `>` regardless of this value. |
| `claimMinIdle` | duration | `5m` | no | Minimum idle time before pending messages can be claimed. |
| `strictValidation` | boolean | `true` | no | Restrict channel/stream names to letters, digits, `: _ . - /`. Control characters are always rejected. |

## Runner

```yaml
runners:
  - type: redis
    options:
      address: localhost:6379
      channel: processed
```

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `address` | string | — | yes | Redis host and port. |
| `username` | string | — | no | Redis ACL username. |
| `password` | string | — | no | Redis password. |
| `db` | integer | `0` | no | Database index 0–15. |
| `tls` | object | disabled | no | Shared TLS options below. |
| `channel` | string | — | one destination mode | Pub/Sub channel. |
| `channelFromMetadataKey` | string | — | no | Metadata key selecting channel. |
| `stream` | string | — | one destination mode | Redis Stream name. |
| `streamFromMetadataKey` | string | — | no | Metadata key selecting stream. |
| `consumerGroup` | string | — | together with `consumerName` | Validated as a pair; used by stream runner group setup. |
| `consumerName` | string | — | together with `consumerGroup` | Validated as a pair. |
| `timeout` | duration | `5s` | no | Redis operation timeout; positive. |
| `streamDataKey` | string | `data` at use | no | Stream field receiving message data. |
| `strictValidation` | boolean | `true` | no | Restrict channel/stream names as described above. |

## Service

```yaml
services:
  - type: redis
    options:
      address: localhost:6379
```

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `address` | string | — | yes | Redis host and port. |
| `username` | string | — | no | Redis ACL username. |
| `password` | string | — | no | Redis password. |
| `db` | integer | `0` | no | Database index 0–15. |
| `tls` | object | disabled | no | Shared TLS options below. |
| `timeout` | duration | `5s` | no | Per-operation timeout; positive. |

### Nested TLS options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `tls.enabled` | boolean | `false` | no | Enable TLS. |
| `tls.certFile` | string | — | no | Client certificate PEM; paired with `keyFile`. |
| `tls.keyFile` | string | — | no | Client key PEM; paired with `certFile`. |
| `tls.caCertFile` | string | — | no | CA PEM for server verification. |
| `tls.clientAuth` | string | `NoClientCert` | no | Server-side client auth mode. |
| `tls.minVersion` | string | `1.2` | no | Minimum TLS version (`1.0`–`1.3`). |
| `tls.insecureSkipVerify` | boolean | `false` | no | Disable peer certificate verification. |
| `tls.serverName` | string | — | no | Certificate verification server name. |

## Behavior

Channel source payload is the published string; metadata contains `channel`. Channel messages have no ACK, NAK, or reply behavior. Stream source payload is the configured stream field (default `data`); absent or non-string/non-byte data returns an error. Stream metadata includes `id` and all non-trace stream fields converted to strings. Stream source supports ACK only when both consumer group and consumer name are configured; ACK removes the entry from the pending list, while NAK leaves it pending for later claiming. Stream runner appends data and W3C trace headers as fields. Channel runner publishes data. Metadata selection falls back to the configured destination when the key is absent or unusable. Redis service Get, Set, and Delete operate on keys; positive TTL is passed to Redis Set.

## Security

Password supports literal text, `env:NAME`, or `file:/absolute/path`; file references must be absolute. TLS uses system roots unless a CA file is configured. Channel and stream names reject control characters; strict validation also rejects characters outside the documented allowlist. Dynamic runner destinations are validated too.
