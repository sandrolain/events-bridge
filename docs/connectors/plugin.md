# plugin connector

The plugin connector starts a local connector plugin and exposes it as an event source or message runner. It provides a source and a runner.

## Examples

```yaml
source:
  type: plugin
  options:
    plugin:
      name: sample
      exec: ./sample-plugin
runners:
  - type: plugin
    options:
      plugin:
        name: sample
        exec: ./sample-plugin
```

## Shared nested `plugin` options

| Key | Type | Default | Required | Meaning |
|---|---|---|---|---|
| name | string | — | yes | Plugin identity. |
| exec | string | — | yes | Executable path. |
| args | []string | [] | no | Process arguments. |
| env | map[string]string | {} | no | Variables added to the inherited process environment. |
| protocol | string | unix | no | `unix` or `tcp` local transport. |
| delay | duration | 500ms | no | Startup retry delay. |
| retry | int | 3 | no | Plugin startup retries; zero is also valid. |
| output | bool | false | no | Forward plugin stdout/stderr to bridge output. |
| statusInterval | duration | 3s | no | Process status check interval. |
| timeout | duration | 5s | no | Plugin operation timeout. |
| allowedPluginsDir | string | empty | no | Required directory boundary when configured for validation. |
| expectedSHA256 | string | empty | required when `verifyHash: true` | Expected executable hash. |
| verifyHash | bool | false | no | Verify executable hash. |
| strictValidation | bool | true | no | Enable strict plugin validation. |

## Source options

| Key | Type | Default | Required | Meaning |
|---|---|---|---|---|
| plugin | object | — | yes | Nested plugin configuration above. |
| config | map[string]string | empty | no | String configuration passed to plugin source. |

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---|---|---|
| plugin | object | — | yes | Nested plugin configuration above. |
| timeout | duration | 5s | no | Runner call timeout. |

## Behavior

The source forwards plugin-produced messages and marks event IDs as stable; it exposes no ACK, NAK, or reply capability in its source implementation. The runner passes message ID, metadata, and data to the plugin, then applies the returned message. Plugin startup, transport, timeout, and processing failures are errors.

## Security

The plugin runs as a local child process. Executable file checks run even when `strictValidation` is disabled; optional directory and SHA-256 checks constrain the executable. TCP transport binds to loopback, and Unix sockets use a private temporary directory.
