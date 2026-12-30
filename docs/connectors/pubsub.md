# pubsub connector

Google Cloud Pub/Sub consumes a subscription as a source and publishes messages to a topic as a runner.

## Source

```yaml
source:
  type: pubsub
  options:
    projectId: example-project
    subscription: incoming
    topic: events
```

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `projectId` | string | — | yes | Google Cloud project ID. |
| `subscription` | string | — | yes | Subscription name. |
| `createIfNotExists` | boolean | `false` | no | Create subscription on startup if absent. |
| `topic` | string | — | yes | Topic name; required by option validation, including when auto-creation is off. |
| `ackDeadline` | integer seconds | `10` | no | Ack deadline when creating subscription. |
| `retainAcked` | boolean | `false` | no | Retain acknowledged messages on created subscription. |
| `retentionDuration` | integer seconds | `86400` | no | Message retention for created subscription; positive. |
| `credentialsFile` | string | — | no | Service account JSON file path. |
| `useWorkloadIdentity` | boolean | `false` | no | Use Workload Identity/ADC. ADC is used when neither auth option is set. |
| `maxMessages` | integer | `1000` | no | Maximum messages received and not yet settled (maximum 10000; a negative value removes the limit). |

## Runner

```yaml
runners:
  - type: pubsub
    options:
      projectId: example-project
      topic: outgoing
```

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `projectId` | string | — | yes | Google Cloud project ID. |
| `topic` | string | — | yes | Destination topic. |
| `credentialsFile` | string | — | no | Service account JSON file path. |
| `useWorkloadIdentity` | boolean | `false` | no | Use Workload Identity/ADC. ADC is used when neither auth option is set. |
| `publishTimeout` | duration | `10s` | no | Publish timeout; positive. |
| `maxMessageBytes` | integer bytes | `10485760` | no | Maximum input data size; cannot exceed 10 MiB. |

## Behavior

Source payload is Pub/Sub message data. The source message ID is the Pub/Sub ID; metadata contains one `attributes` entry with the non-trace attributes rendered as a map string. W3C trace context is read from Pub/Sub attributes. ACK and NAK call the Pub/Sub message settlement methods; reply data is unsupported. Runner copies input metadata into Pub/Sub attributes, without credential metadata keys (`authorization`, `proxy-authorization`, `cookie`, and credential headers configured on the source), and adds the current W3C trace headers, publishes input data, and waits for the publish result. It rejects data larger than `maxMessageBytes`. Project, topic, and subscription names are validated by the connector.

## Security

The credentials file is read as service account JSON; otherwise Google Application Default Credentials are used, including when Workload Identity is selected. This connector does not resolve `env:` or `file:` secret references.
