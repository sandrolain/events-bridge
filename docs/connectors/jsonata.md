# jsonata connector

`jsonata` transforms JSON event payloads with a compiled JSONata expression, or derives metadata values from expressions. It is a runner (`NewRunner`); it is not a source, service, or build source.

## Minimal configuration

```yaml
runners:
  - type: jsonata
    options:
      expression: '{"id": id, "total": $sum(items.price)}'
      timeout: 5s
```

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `expression` | string | — | one mode | Inline JSONata expression. Exclusive with `path` and `metadata`. |
| `path` | string | — | one mode | File containing the expression; exclusive with the other modes. |
| `metadata` | map of string to string | — | one mode | Metadata key to JSONata expression mapping; exclusive with `expression` and `path`. |
| `optionalMetadata` | list of strings | empty | no | Configured metadata keys allowed to evaluate undefined; those keys are set to an empty string. Requires `metadata`; keys must exist there. |
| `maxMetadataValueBytes` | int | `1024` | no | Maximum encoded scalar metadata value bytes; positive. |
| `preservePayload` | bool | false | no | Wrap regular-mode output as `{payload, result}`; incompatible with metadata mode. |
| `exposeMetadata` | bool | true | no | Expose existing metadata as `$metadata` binding. |
| `timeout` | duration | `5s` | no | Per-event evaluation deadline; >0 and at most 60s. |
| `maxExprBytes` | int | `100000` | no | Expression source byte limit; 1..1000000. |
| `maxInputBytes` | int | `1048576` | no | Input payload byte limit; positive. |
| `maxOutputBytes` | int | `10485760` | no | Serialized result byte limit; positive. |
| `enableCaching` | bool | true | no | Enable evaluator expression cache. |
| `cacheSize` | int | `256` | no | Maximum cache entries; positive. |
| `enableConcurrency` | bool | true | no | Enable concurrent sub-expression evaluation. |

## Behavior

In expression/path mode, the parsed JSON payload is the root context (`$`); `$metadata` is available when `exposeMetadata` is true. The result replaces payload unless wrapped by `preservePayload`. Metadata mode evaluates each configured expression against the payload and updates those keys while retaining other metadata. Metadata keys cannot be empty or begin with `eb.`, `eb-`, or `mcp.`. Metadata mode requires a non-null JSON payload. Each metadata expression must return a scalar value, or undefined for a key listed in `optionalMetadata`; required undefined results and invalid metadata values return permanent errors.

Input-size and invalid-JSON errors are permanent. Compilation errors occur at startup. Evaluation, cancellation, timeout, and serialization errors are returned. The connector is a runner only, so it has no ACK/NAK/reply capability of its own.

## Security

Input, output, expression, and metadata-value limits are enforced. The Go evaluator has no filesystem or network access; the connector does not expose custom functions. File mode reads the configured expression path at startup.
