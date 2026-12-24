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
| maxIterations | int | 100000 | no | Configured iteration limit; currently not enforced. |
| verifyScriptHash | bool | false | no | Enable SHA-256 integrity check. |
| expectedSHA256 | string | empty | required when hash verification is enabled | Expected script digest. |
| allowedGlobals | []string | [] | no | Configured global allowlist; currently not enforced. |

## Behavior

The script is loaded and compiled when the runner is created, then invoked for messages. Script and timeout failures are returned as processing errors. Service bindings are supplied by the bridge and are not connector options. This runner does not provide source ACK, NAK, or reply operations.

## Security

The call stack is limited and execution is interruptible by timeout. Hash verification is optional. The code does not implement a complete sandbox; global filtering and iteration enforcement are not active.

The script can access the current message as the global `message`; configured service bindings are exposed under `services`. Mutations to the message are the runner's output. Script compilation errors fail construction, while runtime exceptions fail processing.

`maxIterations` and `allowedGlobals` are accepted configuration keys but do not enforce restrictions in the current implementation. Service operation failures are exposed to the script as operation errors.

The script is evaluated in a fresh Goja VM for each message, so VM globals do not carry over between calls. The message object is the same pipeline input object and is mutated directly.
