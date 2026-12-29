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
| output | bool | false | no | Forward plugin stdout/stderr to bridge output. A line longer than 64 KiB is split into several lines. |
| statusInterval | duration | 3s | no | Process status check interval. |
| timeout | duration | 5s | no | Limit for status and settlement calls, and for the shutdown before the process is killed. |
| allowedPluginsDir | string | empty | no | Directory that must contain the executable. Checked only with `strictValidation`. |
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

The source forwards messages from the plugin and marks event IDs as stable. The bridge settles each message with an ACK or NAK call that carries the message ID; an ACK can include reply data when `reply` is enabled for the source. The runner passes message ID, metadata, and data to the plugin, then applies the returned message. Plugin startup, transport, timeout, and processing failures are errors.

If the source stream returns an error, the call is not implemented, or the plugin process dies while streaming, the source reports a fatal fault and the bridge restarts the pipeline with its [`restart` policy](../configuration.md). The restart closes the plugin and starts a new process. Events already read can remain without ACK or NAK. A source that returns without an error ends normally and is not restarted.

Source and runner entries with the same `plugin.name` in one pipeline share one process.

## Writing a plugin

A plugin is an executable that serves the gRPC service `eventsbridge.plugin.v1.PluginService`. In Go, use the public package `github.com/sandrolain/events-bridge/sdk/plugin`; nothing under `src/` is part of the public API.

```go
package main

import (
	"bytes"
	"context"
	"log/slog"
	"os"

	"github.com/sandrolain/events-bridge/sdk/plugin"
	"github.com/sandrolain/events-bridge/sdk/plugin/proto"
)

func main() {
	err := plugin.Start(plugin.StartOptions{
		Runner: func(_ context.Context, msg *proto.PluginMessage) (*proto.PluginMessage, error) {
			return plugin.NewMessage(msg.GetUuid(), msg.GetMetadata(), bytes.ToUpper(msg.GetData())), nil
		},
	})
	if err != nil {
		slog.Error("plugin failed", "error", err)
		os.Exit(1)
	}
	// Release resources here: Start returns after the shutdown.
}
```

[`examples/external-plugin`](../../examples/external-plugin/README.md) is a complete source and runner in a separate Go module.

### Life cycle

1. The bridge starts the executable and passes the listening address in the environment.
2. `plugin.Start` listens on that address and runs `Setup`. The status is `STARTUP` until `Setup` returns, then `READY`. If `Setup` returns an error, the status is `ERROR` with that message.
3. The bridge asks for the status up to `retry` more times, waiting `delay` between attempts. If the plugin is not `READY` by then, startup fails. Increase `retry` or `delay` for a slow `Setup`.
4. While running, the bridge checks the status every `statusInterval` and logs any status other than `READY`. A bad status does not restart the plugin; a failed source stream does (see [Behavior](#behavior)). A plugin reports a fault with `plugin.SetError`.
5. To stop, the bridge calls `Shutdown` and waits up to `timeout` in total for the process to exit, then kills it. It kills the process at once if the call fails. `Start` cancels the `Setup` context, lets `Setup` and calls in progress finish for up to 3 seconds, cancels the remaining calls, and returns `nil` even if a handler ignores the cancellation. Clean up after `Start` and return from `main`; keep the total below `timeout`.

If the bridge itself is killed, it cannot call `Shutdown` and the plugin process keeps running.

### Calls

| Call | `StartOptions` field | Contract |
|---|---|---|
| `Status` | — | Handled by the SDK. |
| `Shutdown` | — | Handled by the SDK. |
| `Source` | `Source` | Receives the `config` options and streams messages until the stream context is cancelled. An error restarts the pipeline; returning `nil` ends the source. Give each message a unique ID and reuse it when you deliver the same event again. |
| `Ack` | `Ack` | The pipeline succeeded. Can carry reply data and metadata. |
| `Nak` | `Nak` | The pipeline failed. |
| `Runner` | `Runner` | Returns the transformed message, or an error to fail the event. |

A call without a handler returns `Unimplemented`. A plugin that provides `Source` must also provide `Ack` and `Nak`. Repeating the same disposition for an ID must succeed; a conflicting one must return an error.

Handlers can run concurrently.

### Environment

| Variable | Meaning |
|---|---|
| `PLUGIN_ID` | Identifier of this plugin process. |
| `PLUGIN_PROTOCOL` | `unix` or `tcp`. |
| `PLUGIN_ADDRESS` | Socket path, or loopback host and port, to listen on. |

The SDK reads these variables. The process also inherits the bridge environment and receives the variables from `env`.

### Other languages

Generate a server from [`sdk/plugin/proto/plugin.proto`](../../sdk/plugin/proto/plugin.proto). It must listen on `PLUGIN_ADDRESS`, answer `Status` with `STATUS_READY` when it accepts calls, and exit after `Shutdown`.

### Stability

`sdk/plugin` and `sdk/plugin/proto` follow semantic versioning. Within 1.x the protocol only gains fields and calls, and field numbers are never reused. A new call also extends the generated Go interfaces: use `plugin.Start`, or embed `UnimplementedPluginServiceServer`, instead of implementing them directly.

## Security

The plugin runs as a local child process. Executable file checks run even when `strictValidation` is disabled; optional directory and SHA-256 checks constrain the executable. TCP transport binds to loopback, and Unix sockets use a private temporary directory.
