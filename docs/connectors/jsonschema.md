# jsonschema connector

`jsonschema` validates each JSON event against a configured JSON Schema without changing its payload. It is a runner (`NewRunner`); it is not a source, service, or build source.

## Minimal configuration

```yaml
runners:
  - type: jsonschema
    options:
      schema: '{"type":"object","required":["id"]}'
```

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `schema` | string | — | one of schema/path | Inline JSON Schema document. |
| `path` | string | — | one of schema/path | File containing JSON Schema; mutually exclusive with `schema`. |
| `onInvalid` | string | `fail` | no | `fail` returns a permanent error; `mark` annotates metadata and continues. |
| `invalidStatus` | int | unset | no | In mark mode, set `reply.status`; must be 400..599. |
| `maxSchemaBytes` | int | `100000` | no | Schema byte limit; positive. |
| `maxInputBytes` | int | `1048576` | no | Input payload byte limit; positive. |

## Behavior

The JSON payload is decoded and validated; valid input bytes are preserved. Supported schema declarations are draft-07 and 2020-12 (or omitted). In `mark` mode the runner overwrites `schema.valid` with the string `"true"` and `schema.error` with `""` for valid input, leaving any existing `reply.status` in place. Invalid input sets `schema.valid=false` and a sanitized `schema.error`; an optional `invalidStatus` adds `reply.status`. Failure mode returns a permanent error.

Oversized or malformed payloads follow the same `onInvalid` behavior. Schema loading, parsing, and resolution errors fail runner construction. The runner has no source settlement or reply transport; `reply.status` is metadata for downstream handling.

## Security

Schema and payload sizes are bounded. Validation errors are reduced to schema location/keyword text (up to 256 bytes) rather than including payload values or property names. File schemas must be regular files.
