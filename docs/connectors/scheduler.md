# scheduler connector

The scheduler connector emits messages on a cron schedule. It provides a source.

## Example

```yaml
source:
  type: scheduler
  options:
    schedule: "0 */5 * * *"
    timezone: Europe/Rome
    payload: "scheduled"
    metadata:
      origin: timer
```

## Source options

| Key | Type | Default | Required | Meaning |
|---|---|---|---|---|
| schedule | string | — | yes | Cron expression; seconds field is optional. Timezone prefixes are rejected. |
| withSeconds | bool | false | no | Parse schedule with seconds field. |
| timezone | string | UTC | no | IANA timezone used to evaluate schedule. |
| overlap | string | skip | no | `skip`, `concurrent`, or `queue` behavior for overlapping ticks. |
| maxConcurrent | int | 1 | no | Concurrent run limit when overlap is `concurrent`. |
| runOnStart | bool | false | no | Emit an initial run when source starts. |
| runTimeout | duration | 5m | no | Maximum time a scheduled run remains active. |
| payload | string | empty | no | Data bytes emitted for each scheduled event. |
| metadata | map[string]string | empty | no | Metadata copied into each event. |

## Behavior

Each tick emits a message with the configured payload and metadata and a generated event ID. `skip` drops ticks while a run is active; `concurrent` permits up to `maxConcurrent`; `queue` retains one pending tick. ACK completes a run; NAK settles it as failed and permits the queued run to proceed. Reply is unsupported. Invalid cron expressions, timezone names, overlap values, and non-positive limits/timeouts fail source creation; closing stops the scheduler.

Each event sets `scheduler.expression`, `scheduler.scheduledAt`, `scheduler.firedAt`, and `scheduler.sequence`, overwriting configured values under those keys. A tick is dropped when the output channel cannot accept it immediately. `runTimeout` automatically settles an outstanding run when it expires.

For `queue`, at most one tick is retained while work is in flight; further overlapping ticks replace the pending timestamp. `concurrent` drops a tick when the configured concurrency limit is already reached.

The source accepts only one `Produce` call and rejects a negative output buffer size. When the supplied buffer size is zero, it internally creates a one-message channel to allow startup delivery.
