# mongodb connector

The MongoDB connector watches collection change streams as a source, applies document operations as a runner, and exposes configured collection operations as a service. Constructors: `NewSource`, `NewRunner`, and `NewService`.

## Examples

Source:

```yaml
source:
  type: mongodb
  options: {uri: "mongodb://localhost:27017", database: app, collection: events}
```

Runner:

```yaml
runners:
  - type: mongodb
    options: {uri: "mongodb://localhost:27017", database: app, collection: events}
```

Service:

```yaml
services:
  - name: store
    type: mongodb
    options:
      uri: "mongodb://localhost:27017"
      database: app
      queries:
        byId: {kind: read, collection: events, operation: find, params: [id], filter: {id: "{{id}}"}}
```

## Options

### Source

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `uri` | string | — | yes | MongoDB connection URI. |
| `database` | string | — | yes | Database to watch. |
| `collection` | string | — | yes | Collection to watch. |
| `tls` | object | disabled | no | Shared client TLS config: `enabled` false, `certFile`, `keyFile`, `caCertFile`, `minVersion` `1.2`, `insecureSkipVerify` false, `serverName` empty; `clientAuth` defaults `NoClientCert` and is server-only. |
| `fullDocument` | string | `updateLookup` | no | Change stream full-document mode. |
| `pipeline` | list of BSON documents | empty | no | Change stream aggregation pipeline. |
| `resumeAfter` | BSON document | empty | no | Resume token. |
| `startAtOperationTime` | BSON timestamp | empty | no | Starting operation time. |
| `connectTimeout` | duration | 10s | no | Connection timeout; positive. |
| `strictValidation` | bool | true | no | Restrict database/collection identifiers. |

### Runner

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `uri` | string | — | yes | MongoDB URI. |
| `database` | string | — | yes | Destination database. |
| `collection` | string | — | yes | Destination collection. |
| `tls` | object | disabled | no | Same nested settings as source. |
| `operation` | string | `insert` | no | `insert`, `update`, `upsert`, `replace`, or `delete`. |
| `filter` | string | empty | yes, unless `filterFromMetadataKey` is set | Extended JSON filter for update/upsert/replace/delete; it must be valid and must not be an empty document. |
| `filterFromMetadataKey` | string | empty | yes, unless `filter` is set | Metadata key holding a filter as Extended JSON; takes precedence when present. |
| `upsert` | bool | false | no | Enable upsert behavior for update/replace. |
| `connectTimeout` | duration | 10s | no | Connection timeout. |
| `operationTimeout` | duration | 5s | no | Per-operation timeout. |
| `strictValidation` | bool | true | no | Restrict database/collection identifiers. |

### Service

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `uri` | string | — | yes | MongoDB URI. |
| `database` | string | — | yes | Database used by the service. |
| `tls` | object | disabled | no | Same nested settings as source. |
| `connectTimeout` | duration | 10s | no | Connection timeout. |
| `timeout` | duration | 5s | no | Query timeout. |
| `maxRows` | int | 1000 | no | Maximum rows returned; at least 1. |
| `queries` | map of query objects | empty | no | Named service operations. |
| `queries.<name>.kind` | string | — | yes | `read` or `write`. |
| `queries.<name>.collection` | string | — | yes | Collection to access. |
| `queries.<name>.operation` | string | — | yes | Read: `find`. Write: `insertOne` requires a nonempty `document`; `updateOne` requires nonempty `filter` and `update`; `deleteOne` requires a nonempty `filter`. |
| `queries.<name>.params` | list of strings | empty | no | Named input parameters. |
| `queries.<name>.filter` | any | empty | no | Filter document. |
| `queries.<name>.document` | any | empty | no | Document for insert/replace operations. |
| `queries.<name>.update` | any | empty | no | Update document. |
| `queries.<name>.projection` | any | empty | no | Read projection. |
| `queries.<name>.sort` | any | empty | no | Read sort. |
| `queries.<name>.limit` | int | 0 | no | Per-query result limit; zero means no query-specific limit, and a positive value cannot exceed `maxRows`. |

## Behavior

Source messages contain the JSON-encoded change event. Metadata may include `operationType`, `database`, `collection`, `clusterTime`, `documentId`, `updatedFields`, and `removedFields`, when present. Event `_id` is the message ID. Change-stream ACK, NAK, and reply are no-ops; no settlement capability is advertised. Decode and stream errors are logged; decode errors skip that event.

The runner parses input JSON as a document and adds metadata fields only when absent, leaving out credential metadata (`authorization`, `proxy-authorization`, `cookie`, and credential headers configured on the source). `insert` inserts it; `update` applies `$set`; `upsert` replaces with upsert enabled; `replace` replaces with configured `upsert`; `delete` deletes one matching document. Filter selection uses the configured metadata key first, then static Extended JSON. For `update`, `upsert`, `replace` and `delete`, a configuration with neither `filter` nor `filterFromMetadataKey` is refused at startup, and so is a static `filter` that is not valid Extended JSON or is an empty document. An event whose filter is missing or an empty document is an error that runs no operation, so a write never matches every document. Database errors and malformed data/filter return errors.

The service provides named configured operations against its database. Query names must start with a letter and contain alphanumeric characters or underscores. Service results are bounded by `maxRows` and operation timeout.

## Security

TLS client verification is enabled by default when TLS is enabled; `insecureSkipVerify` disables certificate verification. TLS certificate paths refer to PEM files. The `uri` of the source, runner and service accepts literal text, `env:NAME`, or `file:/absolute/path` references, resolved when the connector starts; file contents are trimmed. Keep credentials in protected configuration.
