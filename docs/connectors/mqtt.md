# mqtt connector

MQTT subscribes to broker topics as a source and publishes message data to a topic as a runner.

## Source

```yaml
source:
  type: mqtt
  options:
    address: localhost:1883
    topic: events/#
```

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `address` | string | — | yes | Broker host and port. |
| `topic` | string | — | yes | Subscription topic; MQTT `+` and `#` wildcards are supported. |
| `clientId` | string | generated | no | Client identifier; random secure ID if empty. |
| `consumerGroup` | string | — | no | Shared subscription group. |
| `qos` | integer | `0` | no | Subscription QoS 0–2. |
| `cleanSession` | boolean | `true` | no | Start a clean broker session. |
| `keepAlive` | integer seconds | `60` | no | Keepalive interval; nonnegative. |
| `username` | string | — | no | Broker username. |
| `password` | string | — | no | Broker password. |
| `tls` | object | disabled | no | Shared TLS options below. |
| `messageTimeout` | duration | `10s` | no | Maximum wait for ACK/NAK response. |
| `jwt` | object | disabled | no | Validate JWT from message metadata; nested options below. |

## Runner

```yaml
runners:
  - type: mqtt
    options:
      address: localhost:1883
      topic: processed
      topicFromMetadataKey: mqtt.topic
      qos: 1
```

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `address` | string | — | yes | Broker host and port. |
| `topic` | string | — | yes | Default publish topic. |
| `clientId` | string | generated | no | Client identifier; random secure ID if empty. |
| `qos` | integer | `0` | no | Publish QoS 0–2. With `0`, an event is failed with a retryable error while the connection is down, instead of being dropped silently. A loss during transmission is still possible. With `1` or `2`, the event succeeds only after the broker acknowledges it, so delivery is confirmed. |
| `topicFromMetadataKey` | string | — | no | Metadata key used to override destination topic when present. |
| `retained` | boolean | `false` | no | Retain published message at broker. |
| `username` | string | — | no | Broker username. |
| `password` | string | — | no | Broker password. |
| `tls` | object | disabled | no | Shared TLS options below. |
| `keepAlive` | integer seconds | `60` | no | Keepalive interval; nonnegative. |
| `cleanSession` | boolean | `true` | no | Start a clean broker session. |
| `timeout` | duration | `5s` | no | Limit for the publication of one event, including the broker acknowledgement; positive. |

### Nested TLS options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `tls.enabled` | boolean | `false` | when other `tls` options are set | Enable TLS. Other options without `true` stop startup. |
| `tls.certFile` | string | — | no | Client certificate PEM; paired with `keyFile`. |
| `tls.keyFile` | string | — | no | Client key PEM; paired with `certFile`. |
| `tls.caCertFile` | string | — | no | CA PEM for server verification. |
| `tls.clientAuth` | string | `NoClientCert` | no | Server-side client auth mode. |
| `tls.minVersion` | string | `1.2` | no | Minimum TLS version (`1.0`–`1.3`). |
| `tls.insecureSkipVerify` | boolean | `false` | no | Disable peer certificate verification. |
| `tls.serverName` | string | — | no | Certificate verification server name. |

### Nested JWT options (source)

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `jwt.enabled` | boolean | `false` | when other `jwt` options are set | Enable token validation. Other options without `true` stop startup. |
| `jwt.tokenMetadataKey` | string | `authorization` | no | Metadata key containing token. |
| `jwt.tokenPrefix` | string | `Bearer ` | no | Prefix stripped before validation. |
| `jwt.jwksUrl` | URL | — | when enabled, unless file used | Remote JWKS endpoint. |
| `jwt.jwksFile` | string | — | when enabled, unless URL used | Local JWKS JSON path. |
| `jwt.jwksRefreshInterval` | duration | `1h` | no | Refresh interval; positive. |
| `jwt.issuer` | string | — | when enabled | Expected issuer. |
| `jwt.audience` | string | — | when enabled | Expected audience. |
| `jwt.requiredClaims` | string[] | — | no | Required claim names. |
| `jwt.claimPrefix` | string | `eb-jwt-` | no | Prefix added to claim metadata keys. |
| `jwt.allowedAlgorithms` | string[] | RS256, RS384, RS512, ES256, ES384, ES512 | no | Allowed signing algorithms. |
| `jwt.clockSkew` | duration | `60s` | no | Time claim tolerance; nonnegative. |

## Behavior

The source and the runner try to connect for 15 seconds when they start, then report the last error, such as refused credentials.

Source payload is the MQTT payload. The source subscribes again after each reconnection, so the broker can send its retained messages again. Before authentication, metadata contains only `topic`; therefore with the default `tokenMetadataKey` (`authorization`) every message is rejected: MQTT JWT validation is only usable when the token key is one the source provides. When JWT is enabled, unverified messages are rejected. An invalid JWT is logged and the MQTT message is acknowledged without enqueueing it. Source advertises ACK and NAK: ACK acknowledges the MQTT message, while NAK reports a negative result to the connector's wait path; MQTT does not support reply data through ACK. Runner publishes the input data to the configured topic or a metadata-selected topic and waits for publish completion at the selected QoS.

## Security

Password supports literal text, `env:NAME`, or `file:/absolute/path`; file references must be absolute. TLS uses system roots unless a CA file is configured. When JWT is enabled, the source rejects unverified messages.
