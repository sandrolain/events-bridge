# pgsql connector

The PostgreSQL connector listens for table change notifications as a source, inserts JSON records as a runner, and exposes configured SQL queries as a service. Constructors: `NewSource`, `NewRunner`, and `NewService`.

## Examples

Source:

```yaml
source:
  type: pgsql
  options: {connString: "postgres://app:secret@db/app", table: orders}
```

Runner:

```yaml
runners:
  - type: pgsql
    options: {connString: "postgres://app:secret@db/app", table: events}
```

Service:

```yaml
services:
  - name: orders
    type: pgsql
    options:
      connString: "postgres://app:secret@db/app"
      queries:
        byId: {sql: "SELECT * FROM orders WHERE id = $1", params: [id]}
```

## Options

Defaults below are connector defaults; required reflects validation or constructor checks. Empty collections and strings have no implicit default beyond Go zero values.

### Source

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `connString` | string | — | yes | PostgreSQL connection URI. |
| `table` | string | — | yes | Table monitored for changes. |
| `tls` | object | disabled | no | Client TLS settings; nested fields below. |
| `tls.enabled` | bool | false | when other `tls` options are set | Enable TLS. Other options without `true` stop startup. |
| `tls.certFile`, `tls.keyFile`, `tls.caCertFile` | string | empty | no | Client certificate/key and server CA PEM paths. |
| `tls.clientAuth` | string | `NoClientCert` | no | Server-side setting; client connections do not use it. |
| `tls.minVersion` | string | `1.2` | no | Minimum TLS version (`1.0`–`1.3`). |
| `tls.insecureSkipVerify` | bool | false | no | Skip server certificate verification. |
| `tls.serverName` | string | empty | no | TLS server name override. |
| `maxConns` | int32 | 4 | no | Pool maximum (1–100). |
| `minConns` | int32 | 1 | no | Pool minimum (0–10). |
| `strictValidation` | bool | true | no | Restrict table and generated identifiers to letters, digits, underscore. |

### Runner

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `connString` | string | — | yes | PostgreSQL connection URI. |
| `table` | string | — | yes | Destination table. |
| `otherColumn` | string | empty | no | Extra column used by record insertion helper. |
| `columns` | list of column objects | empty | no | Optional table definition, used to ensure/migrate table. Each object has `name` (string), `type` (string), and `nullable` (bool, false by zero value). |
| `autoMigrate` | bool | false | no | Allow automatic schema changes when columns are provided. |
| `onConflict` | string | `DO NOTHING` | no | Conflict strategy (`DO NOTHING` or `DO UPDATE`). |
| `conflictConstraint` | string | empty | no | Constraint name for conflict handling. |
| `conflictColumns` | string | empty | no | Comma-separated conflict columns. |
| `timeout` | duration | `5s` | no | Limit for the insertion of one event; positive. |
| `tls` | object | disabled | no | Same nested TLS settings as source. |
| `maxConns` | int32 | 10 | no | Pool maximum (1–100). |
| `minConns` | int32 | 2 | no | Pool minimum (0–10). |
| `strictValidation` | bool | true | no | Restrict table/column identifiers. |

### Service

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `connString` | string | — | yes | PostgreSQL connection URI. |
| `queries` | map of query objects | empty | no | Named SQL queries available to service consumers. |
| `queries.<name>.sql` | string | — | yes | SQL using sequential `$1`, `$2`, etc. placeholders. |
| `queries.<name>.params` | list of strings | empty | no | Input parameter names, in placeholder order. |
| `tls` | object | disabled | no | Same nested TLS settings as source. |
| `maxConns` | int32 | 10 | no | Pool maximum (1–100). |
| `minConns` | int32 | 2 | no | Pool minimum (0–10). |
| `timeout` | duration | 5s | no | Connection/query timeout. |
| `maxRows` | int | 1000 | no | Maximum returned rows per query. |

## Behavior

The source installs a PostgreSQL trigger/function for the configured table and listens on `<table>_changes`. Each notification payload is message data; metadata contains `channel`; the ID is a SHA-256 hash of channel plus payload. It has no ACK, NAK, or reply support. Notifications are not a durable change log. When the connection is lost, the source connects again, with a delay that grows from 1 to 30 seconds, and does not receive the changes made in the meantime.

The runner parses input data as a JSON object, adds input metadata as fields only where the record has no such key, leaving out credential metadata (`authorization`, `proxy-authorization`, `cookie`, and credential headers configured on the source), then inserts into the configured table. Data fields are stored as they are, even when named like a credential key. Database, parsing, metadata, or insert failures return errors. It has no output metadata contract.

The service validates query names and contiguous positional placeholders, requires exactly the configured parameter names at execution, and returns rows as maps keyed by column names. A query exceeding `maxRows` fails; each execution has `timeout` bound.

## Security

`connString` resolves `env:NAME` and `file:/absolute/path` secrets as well as plain values. File secret paths must be absolute. An omitted or disabled connector `tls` block leaves TLS settings parsed from `connString` in effect; an enabled block replaces the parsed TLS configuration. In `connString`, `sslmode=verify-ca` without `sslrootcert` also checks the host name of the server. The driver supports PostgreSQL 15 and later. Client TLS supports custom CA and mutual TLS. Strict identifier validation is enabled by default; identifiers are limited to PostgreSQL's 63-character maximum.
