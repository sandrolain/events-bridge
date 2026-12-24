# sqlite connector

The SQLite connector provides a local database service for named SQL queries, key/value access, and command execution. It has a `NewService` constructor only.

## Example

```yaml
services:
  - name: local
    type: sqlite
    options:
      path: ./state/events.db
      queries:
        recent: {kind: read, sql: "SELECT id, body FROM events WHERE id = ?1", params: [id]}
```

## Options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `path` | string | — | yes | Database file path. |
| `readOnly` | bool | false | no | Open only the read handle; disallows init statements and writes. |
| `timeout` | duration | 5s | no | Query/operation timeout; must be positive. |
| `maxRows` | int | 1000 | no | Maximum rows returned by a read query; at least 1. |
| `cleanupInterval` | duration | 1m | no | Expiry cleanup cadence for key/value entries; positive. |
| `queries` | map of query objects | empty | no | Named SQL operations. |
| `queries.<name>.kind` | string | — | yes | `read` or `write`. |
| `queries.<name>.sql` | string | — | yes | SQL statement. |
| `queries.<name>.params` | list of strings | empty | no | Parameter names in SQL binding order. |
| `init` | list of strings | empty | no | SQL statements run at startup in one transaction; make them idempotent. |

## Behavior

A service entry uses the top-level `name`, `type: sqlite`, and `options` shape shown above. Query names must begin with a letter and contain letters, digits, or underscores. Queries require numbered `?N` placeholders that consistently match declared parameter names and are contiguous. Read SQL must begin with `SELECT`, `WITH`, or `VALUES`. Reads return rows as maps; writes return `rowsAffected` and also `lastInsertId` for statements beginning with `INSERT` or `REPLACE`. SQL and parameter errors are returned to the caller. The service also implements key/value get/set/delete and command execution; the bridge grants those capabilities per runner.

On writable startup, the connector creates the parent directory and database file, enables WAL mode and a five-second SQLite busy timeout, creates its internal `eb_kv` table/index, and runs configured init statements. It opens a separate read-only handle for reads. In `readOnly` mode the database must already exist and no cleanup loop runs. Key/value expiry cleanup runs at `cleanupInterval` for writable services.

## Security

Writable database files are created with mode `0600`; parent directories use `0700`. Paths containing `?`, `#`, NUL, or beginning with `file:` are rejected. The service resolves paths to absolute paths. SQL in `init` is executed as configured and must be trusted configuration.
