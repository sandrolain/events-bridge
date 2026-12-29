# jsonlogic connector

`jsonlogic` evaluates a JSONLogic rule against each JSON event and replaces the payload with the rule result. It is a runner (`NewRunner`); it is not a source, service, or build source.

## Minimal configuration

```yaml
runners:
  - type: jsonlogic
    options:
      logic: '{"==": [{"var": "data.status"}, "ready"]}'
```

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `path` | string | — | one of path/logic | File containing a JSONLogic rule. |
| `logic` | string | — | one of path/logic | Inline JSONLogic JSON; mutually exclusive with `path`. |
| `preservePayload` | bool | false | no | Return `{payload: input, result: value}` instead of only the result. |
| `timeout` | duration | `5s` | no | Per-event evaluation deadline; >0 and at most 60s. |
| `maxLogicBytes` | int | `100000` | no | Rule source byte limit; 1..1000000. |
| `allowedOperations` | list of strings | empty | no | Allowed operation names; empty allows all supported operations. |
| `maxInputBytes` | int | `1048576` | no | Input payload byte limit; positive. |
| `maxOutputBytes` | int | `10485760` | no | Serialized output byte limit; positive. |
| `maxComplexity` | int | `1000` | no | Maximum operation count; positive. |

## Behavior

Input decoding accepts top-level JSON `null`, which becomes a nil map; other input must decode as a JSON object. The rule receives `{metadata: <metadata map>, data: <decoded object>}`. Its result becomes the JSON payload, optionally wrapped with the input under `preservePayload`. Existing metadata remains unchanged. This runner does not implement settlement or replies; the bridge owns ACK/NAK.

Rule JSON, complexity, and configured operation allow-list are validated at startup. Input-size and JSON decode failures are permanent message errors. Evaluation errors and deadline expiry are returned as processing errors. Output serialization and size overflow also return errors.

## Security

Rule size, operation count, input, and output are bounded. `allowedOperations` can restrict rule operators; an empty list leaves the library's supported operations available.
