# acp connector

`acp` runs an ACP agent in Docker or locally to work with an event's attached workspace and produce a response, payload update, and workspace patch metadata. It is a runner (`NewRunner`); it is not a source, service, or build source.

The [compatibility policy](../compatibility.md) does not cover this connector: its options, metadata keys and behaviour can change in a minor version.

## Minimal configuration

```yaml
runners:
  - type: acp
    options:
      prompt: Review this event and update its workspace artifacts if needed.
      githubToken: env:GITHUB_TOKEN
```

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `mode` | string | `docker` | no | Agent launch mode: `docker` or `local`. |
| `command` | string | `copilot` in local mode | no | Local agent executable. |
| `args` | list of strings | ACP safe argument set in local mode | no | Local agent arguments. |
| `dockerBinary` | string | `docker` | no | Docker executable in Docker mode. |
| `dockerContext` | string | empty | no | Docker context selector. |
| `image` | string | pinned Copilot CLI image | no | Agent container image in Docker mode. |
| `githubToken` | string | empty | Docker mode requires a resolved value | GitHub token; accepts literal, `env:NAME`, or `file:/absolute/path`. |
| `model` | string | empty | no | Model selector passed to the agent session. |
| `prompt` | string | — | yes | Instruction sent to the agent with event context. |
| `timeout` | duration | `10m` | no | Maximum runner operation duration; positive. |
| `maxOutputBytes` | int64 | `1048576` | no | Maximum agent output/patch byte limit; positive. |
| `outputMode` | string | `legacy` | no | `legacy` uses agent response as payload when no payload was written; `explicit` leaves the payload unchanged unless agent writes one. |

## Behavior

The event must have an attached workspace. The runner supports macOS and Linux. It supplies event data and metadata, without credential metadata keys, plus read-only original-event and mutable pipeline-payload URIs, to the agent. Non-text payload bytes are not embedded in the prompt; the agent is directed to use the event-payload tools. Agent output is stored as `agent.output`. If the agent writes a payload, that becomes the event payload; otherwise legacy mode uses the agent response. When a workspace snapshot exists, a bounded patch is generated and metadata includes `agent.patch`, `agent.patch_sha256`, `agent.snapshot.repository`, and `agent.snapshot.commit`.

Startup, process, ACP protocol, timeout, output-limit, workspace, and patch failures return errors. This runner does not own source ACK/NAK or provide reply transport.

## Security

Docker mode requires a GitHub token. `env:` and absolute-path `file:` secret references are supported. The token is resolved for each event during `Process`, so changes to a referenced secret file take effect without restarting. Agent execution uses an allowlisted environment; local mode's default arguments disable built-in MCPs and deny read, write, and shell tools while allowing the event-artifacts tool. ACP's event-artifact MCP endpoint requires bearer authentication and limits request bodies to 4 MiB. Agent output and patches are bounded by `maxOutputBytes`.
