# es5 connector

The ES5 connector runs a JavaScript ES5 script to process each pipeline message. It provides a runner and can bind configured services through the runner framework.

## Example

```yaml
runners:
  - type: es5
    options:
      path: ./transform.js
      timeout: 5s
```

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---|---|---|
| path | string | — | yes | Script file to compile and execute. |
| timeout | duration | 5s | no | Per-message execution timeout. |
| maxCallStackSize | int | 1000000 | no | Goja call-stack limit. |
| verifyScriptHash | bool | false | no | Enable SHA-256 integrity check. |
| expectedSHA256 | string | empty | required when hash verification is enabled | Expected script digest. |

## Behavior

The script is loaded and compiled when the runner is created, then invoked for messages. Script and timeout failures are returned as processing errors. Service bindings are supplied by the bridge and are not connector options. This runner does not provide source ACK, NAK, or reply operations.

## Security

The call stack is limited and execution is interruptible by timeout. Hash verification is optional. The runner is not a complete sandbox: loops are bounded only by `timeout`, and scripts can use every built-in global.

The script can access the current message as the global `message`; configured service bindings are exposed under `services`. Mutations to the message are the runner's output. Script compilation errors fail construction, while runtime exceptions fail processing.

**Breaking change:** `maxIterations` and `allowedGlobals` were removed because they never had an effect. Configurations that set them no longer load; use `timeout` to bound execution.

Service operation failures are exposed to the script as operation errors.

The script is evaluated in a fresh Goja VM for each message, so VM globals do not carry over between calls. The message object is the same pipeline input object and is mutated directly.
