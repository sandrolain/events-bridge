# expr connector

`expr` evaluates one configured expression against each JSON event and replaces its payload with the boolean result. It is a runner (`NewRunner`); it is not a source, service, or build source.

The documented example cannot load through the bridge because the loader requires `NewRunnerConfig`, while this connector exports `NewExprRunnerConfig`.

## Minimal configuration

```yaml
runners:
  - type: expr
    options:
      expression: 'data.amount > 0'
```

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `expression` | string | — | yes | Expression evaluated for each event. |
| `preservePayload` | bool | false | no | Output `{payload: input, result: bool}` instead of only the result. |
| `timeout` | duration | `5s` | no | Evaluation deadline; must be >0 and at most 60s. |
| `maxExpressionLength` | int | `10000` | no | Expression byte limit; 1..100000. |
| `allowedFunctions` | list of strings | empty | no | Restrict calls to listed functions; empty allows all supported functions. |
| `maxInputSize` | int | `1048576` | no | Maximum input payload bytes; must be positive. |
| `maxOutputSize` | int | `10485760` | no | Maximum serialized output bytes; must be positive. |
| `disableBuiltins` | bool | false | no | Disable built-in functions. |
| `allowUndefined` | bool | false | no | Permit undefined variables during evaluation. |

## Behavior

Input decoding accepts top-level JSON `null`, which becomes a nil map; other input must decode as a JSON object. The expression receives `{metadata: <metadata map>, data: <decoded object>}`. The result is serialized as JSON `true` or `false`, or wrapped with that input when `preservePayload` is enabled. Existing metadata is not changed. The runner does not settle source messages or support replies; ACK/NAK remain the bridge's responsibility.

Input-size and JSON decoding failures are permanent message errors. Expression evaluation errors and timeouts are returned as processing errors; output-size overflow also returns an error. Expression syntax and function restrictions are checked when the runner is created.

## Security

Expression length, input, and output limits are configurable. Function calls can be restricted with `allowedFunctions` or disabled with `disableBuiltins`; undefined variables are rejected by default. The shared expression evaluator applies its own expression validation.
