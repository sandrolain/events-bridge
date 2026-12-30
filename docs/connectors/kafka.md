# kafka connector

Kafka consumes a topic as a source and writes messages to a topic as a runner.

## Source

```yaml
source:
  type: kafka
  options:
    brokers: [localhost:9092]
    topic: events
    partitions: 1
    replicationFactor: 1
```

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `brokers` | string[] | — | yes | Broker addresses; at least one. |
| `groupId` | string | — | no | Consumer group for load balancing and offset commits. |
| `topic` | string | — | yes | Topic to consume; created if absent. |
| `partitions` | integer | — | yes | Partition count when creating topic; positive. |
| `replicationFactor` | integer | — | yes | Replication factor when creating topic; positive. |
| `minBytes` | integer | `1` | no | Minimum fetch size; positive. |
| `maxBytes` | integer | `10485760` | no | Maximum fetch size; positive. |
| `maxWait` | duration | `10s` | no | Maximum fetch wait. |
| `tls` | object | disabled | no | Shared TLS options below. |
| `sasl` | object | disabled | no | SASL options below. |
| `startOffset` | string | `latest` | no | Initial offset when no committed group offset: `earliest` or `latest`. |

## Runner

```yaml
runners:
  - type: kafka
    options:
      brokers: [localhost:9092]
      topic: processed
      partitions: 1
      replicationFactor: 1
```

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `brokers` | string[] | — | yes | Broker addresses; at least one. |
| `topic` | string | — | yes | Destination topic; created if absent. |
| `partitions` | integer | — | yes | Topic partition count; positive. |
| `replicationFactor` | integer | — | yes | Topic replication factor; positive. |
| `batchSize` | integer | `100` | no | Maximum batch message count; positive. |
| `batchTimeout` | duration | `10ms` | no | Maximum wait to fill a batch; positive. Each event waits for its batch, so a high value slows a pipeline unless many `routines` publish together. |
| `writeTimeout` | duration | `10s` | no | Write operation timeout; positive. An event fails after `batchTimeout` plus `writeTimeout`. |
| `requiredAcks` | integer | `-1` | no | Broker acknowledgements: -1 all, 0 none, 1 leader. |
| `async` | boolean | `false` | no | Fire-and-forget asynchronous writes. |
| `tls` | object | disabled | no | Shared TLS options below. |
| `sasl` | object | disabled | no | SASL options below. |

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

### Nested SASL options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `sasl.enabled` | boolean | `false` | when other `sasl` options are set | Enable SASL. Other options without `true` stop startup. |
| `sasl.mechanism` | string | — | when enabled | `PLAIN`, `SCRAM-SHA-256`, or `SCRAM-SHA-512`. |
| `sasl.username` | string | — | when enabled | SASL username. |
| `sasl.password` | string | — | when enabled | SASL password. |

## Behavior

Source data is Kafka value; metadata keys are `topic`, `partition`, and `offset`. Message ID is the Kafka key, and W3C trace context is read from headers. The source advertises only ACK, and only when `groupId` is configured. Its NAK callback marks an offset blocked without requesting broker redelivery. Runner publishes the input data with its message ID as Kafka key, and copies metadata into Kafka headers, without credential metadata keys (`authorization`, `proxy-authorization`, `cookie`, and credential headers configured on the source), alongside trace headers. Each write has a fixed `10s` context deadline. Synchronous writes wait for broker acknowledgement; async writes do not. Topic creation/verification occurs when the connector starts. With `groupId`, the source also reads partitions added later, within a few seconds.

## Security

TLS uses system roots unless `caCertFile` is set; `insecureSkipVerify` disables peer verification. SASL password supports literal text, `env:NAME`, or `file:/absolute/path`; file references must be absolute.
