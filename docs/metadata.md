# Metadata keys

The metadata keys that the bridge and its connectors write. `ifExpr`, `filterExpr`, `*FromMetadataKey` options and runners can read them.

Key names are case-sensitive. Metadata from the source stays on the event until a runner replaces it. Runners add their keys to it.

These names are covered by the [compatibility policy](compatibility.md), except those of `acp`.

## Bridge

| Key | Written by | Value |
|---|---|---|
| `eb.event.id`, `eb.event.type`, `eb.event.topic`, `eb.event.time`, `eb.event.source`, `eb.event.parentId`, `eb.event.rootId`, `eb.event.depth`, `eb.event.expires` | `emit` runner | Identity and origin of a derived event. See [derived events](configuration.md#durable-derived-events). |
| `eb.error.runnerIndex`, `eb.error.runnerType`, `eb.error.class`, `eb.error.message`, `eb.error.time` | `onFailure` | Failure record. See [on-failure destinations](configuration.md#on-failure-destinations). |
| `http.method`, `http.path`, `http.query.<name>`, `http.header.<name>` | route matching | Visible only to `route.metadata`, for events of the `http` source. Not part of the event. See [runner routing](configuration.md#runner-routing). |

Runners write two reserved groups:

| Key | Effect |
|---|---|
| `reply.status` | Status of the reply, an integer from 200 to 599. It needs `source.reply: true`. |
| `reply.<name>` | Metadata of the reply, for sources that can send it. |

## Sources

| Source | Keys |
|---|---|
| `cli`, `grpc`, `plugin` | The metadata sent by the command, client or plugin |
| `coap` | CoAP option names, such as `ContentFormat` |
| `filesystem` | `filesystem.event.batch`, `filesystem.event.incomplete`, `filesystem.event.lostEvents` |
| `git` | `git.repository`, `git.commit`, `git.url`, each present when known |
| `http` | `method`, `path` and one key per request header, in lowercase: `X-Tenant` becomes `x-tenant` |
| `internal` | The metadata selected by `emit`, and the `eb.event.*` keys |
| `kafka` | `topic`, `partition`, `offset` |
| `mcp` | `mcp.tool`, `mcp.client` |
| `mongodb` | `operationType`, `database`, `collection`, `clusterTime`, `documentId`, `updatedFields`, `removedFields`, each present when the change event has it |
| `mqtt` | `topic` |
| `nats` | `subject` and one key per message header, with its original case |
| `nats` with `mode: kv-watch` | `key`, `bucket`, `revision`, `operation`, `created` |
| `pgsql` | `channel` |
| `pubsub` | `attributes`, all attributes rendered as one string |
| `redis` channel | `channel` |
| `redis` stream | `id` and one key per field of the entry |
| `scheduler` | The configured metadata, `scheduler.expression`, `scheduler.scheduledAt`, `scheduler.firedAt`, `scheduler.sequence` |

W3C trace headers are never copied into metadata.

JWT verification, in the `jwt` runner and in the sources that support it, adds `<claimPrefix><claim>`, `<claimPrefix>verified` and, after a failure in the runner, `<claimPrefix>error`. The default prefix is `eb-jwt-`.

## Runners

| Runner | Keys |
|---|---|
| `acp` | `agent.output`, `agent.patch`, `agent.patch_sha256`, `agent.snapshot.repository`, `agent.snapshot.commit` |
| `cli`, `function`, `plugin`, `wasm` | The metadata returned by the command, function, plugin or module |
| `coap` | `coap.status`, `coap-content-format` |
| `es5` | The metadata set by the script |
| `jsonata` | The keys named in `metadata` |
| `docker` | `docker.output`, `docker.output_truncated`, `docker.exit_code` |
| `filesystem` | `filesystem.publish.release`, `filesystem.publish.path`, `filesystem.publish.changed` |
| `git` | `git.import.repository`, `git.import.commit` |
| `gpt` | `gpt_model`, `gpt_finish_reason`, `gpt_created` |
| `http` | `http.status` and one key per response header, in lowercase |
| `jsonschema` | `schema.valid`, `schema.error`, and `reply.status` when `invalidStatus` applies |
| `template` | The key named by `metadataKey` |

Runners not listed add no keys of their own.
