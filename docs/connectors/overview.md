# Connector notes

Cross-connector behavior. Each connector also has its own page in this directory.

### Sources & Targets

- **HTTP/HTTPS**: REST APIs and webhooks
- **MQTT**: IoT messaging protocol
- **NATS**: Cloud-native messaging system
- **Kafka**: Distributed event streaming
- **Redis**: Streams and Pub/Sub
- **PostgreSQL**: Database polling and LISTEN/NOTIFY
- **CoAP**: Constrained Application Protocol
- **Google Pub/Sub**: Cloud messaging
- **Git**: Repository monitoring
- **CLI**: Command-line input/output
- **Scheduler**: Cron-style in-memory event source
- **MCP**: Authenticated streamable HTTP tools backed by the event pipeline; see the [MCP source example](../../examples/mcp-source/README.md)

### Git source

The Git source checks for new commits immediately, then at `pollInterval`
(default `10s`). Set `pollInterval: 0s` to perform a single check and stop.
Cancellation or source shutdown interrupts polling and pending event sends.

Each payload entry describes a changed file relative to the commit's first
parent (including merge commits). Root commits include all their files.
Additions, modifications and deletions are included, and renames include both
old and new paths when they match the filter. Entries retain the keys `commit`,
`message`, `author`, `email`, `when` and `file`.

The optional `subdir` filters by repository-relative directory components.
For example, `apps/site` includes `apps/site/index.html` but excludes
`apps/site-old/index.html`. Leading/trailing slashes and `./` are normalized.
An empty value or `.` includes all paths. If no changed path matches, no event
is emitted, including when unrelated commits change other directories.

### Scheduler source

The scheduler emits one event per schedule tick. `schedule` is required; set
`withSeconds: true` to use six-field cron expressions. The timezone defaults to
UTC. Schedule timezone prefixes (`CRON_TZ=` and `TZ=`) are unsupported; use
`timezone` instead.

| Option | Default | Behaviour |
|---|---:|---|
| `schedule` | required | Cron expression for the single job |
| `withSeconds` | `false` | Parse a seconds field when true |
| `timezone` | `UTC` | IANA timezone used for the schedule |
| `overlap` | `skip` | `skip`, `concurrent`, or `queue` |
| `maxConcurrent` | `1` | Maximum in-flight events for `concurrent` |
| `runOnStart` | `false` | Emit once when the source starts |
| `runTimeout` | `5m` | Release an unsettled event's overlap slot after this duration |
| `payload` | empty | Event payload text |
| `metadata` | empty | User metadata copied onto each event |

The source adds `scheduler.expression`, `scheduler.scheduledAt`,
`scheduler.firedAt`, and `scheduler.sequence` metadata. Both time values are
the callback time (including when a queued tick is later emitted), not the
nominal cron instant. For `30 2 * * *` in `Europe/Rome`, the spring-forward
2:30 occurrence is skipped and the fall-back repeated hour fires once.

`skip` drops a tick while one event is in flight. `concurrent` admits up to
`maxConcurrent` in-flight events. `queue` retains one pending tick and emits it
after the current event settles; newer ticks replace that pending tick. A full
output channel drops a tick. A `buffer` of `0` is treated as `1`.

The source supports ACK and NAK settlement, but not replies. An ACK or NAK frees
the event's slot. A message discarded during shutdown draining or lost to a
runner panic is not settled; its slot is freed only when `runTimeout` expires.
State is held in memory, there is no catch-up after downtime, only one schedule
is supported per source, and operation assumes a single bridge instance.

### Runners

- **Git**: imports an allowlisted repository ref into the current event workspace
- **Docker**: runs a configured command with the current workspace bind-mounted at `/workspace`
- **HTTP**: can publish a workspace file as the request body
- **WASM**: WebAssembly modules for custom logic
- **ES5**: JavaScript transformation (Goja engine)
- **Expr**: Expression language for filtering and transformations
- **JSONLogic**: JSON-based logic rules
- **GPT**: OpenAI integration for AI-powered processing
- **ACP**: Agent Client Protocol runner using either a hardened container or a local process, with MCP-mediated event artifact access
- **Plugin**: Custom Go plugins
- **Email**: sends the payload over SMTP ([details](email.md))
- **Telegram**: sends the payload to a Telegram chat ([details](telegram.md))
- **Template**: renders the payload or a metadata value from a [pongo2](https://github.com/flosch/pongo2) template

**Breaking change:** The `adk` runner was removed, and configurations that use `type: adk` no longer load. Use the `acp` runner as the agent runner; see the ACP example below.

**Breaking change:** The unused `batchSize` and `batchWait` options of the `gpt` runner were removed. Configurations that set them no longer load.

Workspace-using runners share one temporary filesystem for the event attempt. A source may contribute files, Git can import a configured snapshot, and Docker changes are visible to later runners, including additions, renames, and deletions. The bridge closes and removes the workspace after ACK or NAK. A runner error stops the event; an already completed HTTP publication remains at its destination.

HTTP source multipart file ingestion is opt-in with `acceptMultipartFiles: true`. Each uploaded file is copied into the workspace before the request is released, subject to the request body and workspace write limits. The HTTP parser sanitizes multipart filenames to relative basenames. Git runner references come from either configured metadata keys or JSON payload paths. A URI can use `?ref=main` or `?ref=<full-commit-hash>`; an omitted ref selects the remote default branch. The configured `allowedRepositories` list is checked before cloning. HTTP and HTTPS redirects are rejected to keep the effective repository within the allowlist. Git credentials come only from runner configuration and are never copied into `git.url` metadata.

The HTTP source copies typed request fields into the runner input. `requestHeaders` is the allowlist for headers exposed through that request view; repeated values and query parameters remain separate. `maxBodyBytes` (10 MiB), `maxHeaderBytes` (64 KiB), and `maxResponseBytes` (10 MiB) bound request and response data. `maxConcurrentRequests` (128) bounds admitted work and returns 503 when full. The timeout starts at request ingress and includes queueing and runner execution. Explicit HTTP replies can set a status, repeated headers, and binary body; legacy payload/metadata replies remain supported.

HTTP source ingress can be restricted with `source.options.routes`, a list of method/path rules using Go `net/http.ServeMux` path patterns. A request outside the allowlist is rejected before event creation (404 for an unknown path, 405 with `Allow` for a known path and disallowed method). These source rules control admission; `runners[].route.metadata` independently chooses which runner handles an admitted event. The older singular `method` and `path` options remain supported and cannot be combined with `routes`.

The `function` runner builds Go or TypeScript code from a nested Git or filesystem build-source provider, smoke-tests it, and activates immutable local releases. Git branches are polled for updates; filesystem sources are snapshotted only at Events Bridge startup/restart. Function invocations accept any event source and carry event ID, byte data, and metadata; HTTP method/path/query/allowlisted headers and an explicit response are optional transport fields. The events-bridge function frame (magic `EVBF`) uses a binary envelope (version, type, event ID bytes, metadata, HTTP fields, status, body length) followed by the bounded raw body; the envelope is defined in `sdk/evbf`. The response frame is read from file descriptor 3, so function stdout and stderr are never parsed as protocol data; with `options.captureOutput: true` they are recorded as logs for the invocation, limited to 64 KiB and 1000 lines per invocation, and redacted like other captured output. Functions are not supported on platforms without file descriptor 3 support, such as Windows. Function response data replaces the event data and response metadata merges into the event metadata. For HTTP events, the function must also return a valid status and may return repeated headers. Functions execute as the Events Bridge OS user. For a private Caddy reverse-proxy example with no Docker socket, see [examples/http-function](../../examples/http-function/README.md).

Git build sources accept `subdir` to snapshot a repository-relative directory at the build root. Empty or `.` selects the repository root; for example, `subdir: functions/example` exposes that directory's files directly to the function build. The directory must exist in the selected commit. Symlinks and submodules remain unsupported, and `maxFiles` and `maxBytes` apply to the selected subtree.

Git imports are merged under the configured destination. Existing files are retained unless `overwrite: true`; file-directory collisions remain errors. The runner records the imported URL and exact commit in `git.import.repository` and `git.import.commit`. Git checkouts live outside the mountable workspace and are removed after import.

The Docker runner takes an argument array and mounts the attempt workspace at `/workspace`. The Docker daemon must be able to access the bridge host path. Timeout, cancellation, command failure, and bridge cleanup remove the named container before workspace cleanup. Exit status and bounded logs are recorded in metadata, separate from the event payload.

The ACP runner creates an attempt-scoped virtual workspace for events from any source, including NATS, Kafka, HTTP, and gRPC. Git context is optional: when both configured repository and commit metadata are present, the workspace includes that exact commit snapshot and agent file changes are returned in `agent.patch` with a SHA-256 digest in `agent.patch_sha256`; the bridge does not apply the patch to the source repository. When no repository ID is present, the runner receives a temporary workspace; a Git source without a configured repository ID does not turn its commit hash into an invalid partial snapshot. A configured repository without its commit, an unconfigured repository, or a commit unavailable in the configured local repository fails explicitly.

```yaml
workspace:
  repositories:
    events: /srv/events-repository
  readPaths: ["."]
  writePaths: ["src"]
  maxSnapshotBytes: 134217728
  maxReadBytes: 1048576
  maxWriteBytes: 1048576
  maxPatchBytes: 1048576

source:
  type: git
  options:
    repositoryId: events
    path: /srv/events-repository
    remoteUrl: https://example.invalid/events.git
    branch: main

runners:
  - type: acp
    options:
      mode: docker
      prompt: Review the event and make the requested source changes.
      outputMode: explicit
      timeout: 10m
      maxOutputBytes: 1048576
```

The ACP runner supports `mode: docker` (default) and `mode: local`; both expose list/read/write and payload access through an attempt-scoped MCP HTTP endpoint. Snapshot files use `event://` URIs. The immutable source bytes are exposed read-only as `event-data://<attempt-id>/data`; the current pipeline payload is separate and mutable at `event-payload://<attempt-id>/data`. These schemes cannot collide with snapshot files named `data`, and neither payload artifact enters a Git patch. ACP reads and writes payload bytes as base64; if the agent writes a replacement, those bytes become the message data for subsequent runners and its text response is recorded in `agent.output`. If no replacement is written, the existing response-as-message-data behavior is preserved. Payload reads and writes use the configured `maxReadBytes` and `maxWriteBytes` limits. Events without payload still run; the agent can create one using `write_event_payload`. UTF-8 event data may also be included in the prompt as text, while non-UTF-8 bytes are not converted to text. Event artifact paths are not passed to the ACP client as host paths. Docker mode starts the official Copilot CLI container through the Docker CLI, with no workspace or Docker socket mount, a read-only root, a non-root identity, dropped capabilities, no-new-privileges, bounded memory/CPU/processes, and temporary writable storage. Local mode starts an ACP command directly as a child process with a fresh temporary working directory; it does not require Docker, but it runs with the host user's OS permissions and is not an OS sandbox. Its default Copilot arguments disable built-in filesystem and shell tools, disable built-in MCP servers, and allow the event-artifacts MCP server. Keep local mode for trusted agents and host environments. Docker mode's context is explicit when configured, otherwise it resolves the active Docker CLI context and fails if that daemon is unavailable. Docker mode allows normal container network egress; restrict Docker networking separately if provider-only egress is required.

For new ACP pipelines, set `outputMode: explicit`: only a `write_event_payload` call changes the pipeline payload, while the text response is stored in `agent.output`. The default `legacy` mode keeps existing response-as-payload behavior when no write occurs.

```yaml
# Git source → Git import → Docker → HTTP file publication
workspace:
  repositories:
    events: /srv/events-repository
  readPaths: ["."]
  writePaths: ["."]
  maxSnapshotBytes: 134217728
  maxReadBytes: 10485760
  maxWriteBytes: 10485760

source:
  type: git
  options:
    repositoryId: events
    path: /srv/events-repository
    remoteUrl: https://example.invalid/team/events.git
    branch: main

runners:
  - type: git
    options:
      referenceFrom: metadata
      repositoryPath: git.url
      refPath: git.commit
      allowedRepositories:
        - https://example.invalid/team/events.git
      destination: imported
      maxBytes: 134217728
  - type: docker
    options:
      image: alpine:3.23
      command: ["sh", "-c", "mkdir -p build && printf 'ok\\n' > build/report.txt"]
      timeout: 5m
      workingDir: /workspace
  - type: http
    options:
      method: POST
      url: https://publisher.example.invalid/events/report
      filePath: build/report.txt
      timeout: 30s
```

```yaml
# HTTP multipart upload → Docker → HTTP file publication
source:
  type: http
  options:
    address: 0.0.0.0:8080
    method: POST
    path: /build
    acceptMultipartFiles: true
    maxBodyBytes: 10485760
    maxHeaderBytes: 65536
    maxResponseBytes: 10485760
    maxConcurrentRequests: 128

runners:
  - type: docker
    options:
      image: alpine:3.23
      command: ["sh", "-c", "mkdir -p artifacts && cp input.txt artifacts/report.txt"]
      timeout: 5m
  - type: http
    options:
      method: POST
      url: https://publisher.example.invalid/events/report
      filePath: artifacts/report.txt
      timeout: 30s
```

The HTTP runner forwards message metadata as request headers, except credentials: `Authorization`, `Proxy-Authorization`, `Cookie`, `Set-Cookie`, `X-API-Key` and the API key, JWT token and signature header names configured on the source are not forwarded (names match case-insensitively). Set `forwardSensitiveMetadata: true` to forward them too. **Breaking change:** earlier releases forwarded them by default. Set `forwardMetadata` to an exact, case-sensitive list to forward only those metadata keys; an empty list disables metadata forwarding. Configured `headers` and trace propagation headers are unaffected. This option also applies when `filePath` supplies the request body.

```yaml
- type: acp
  options:
    dockerBinary: docker
    dockerContext: colima # optional; omit to use the active Docker CLI context
    image: ghcr.io/github/copilot-cli:1.0.117@sha256:b0c9fef096b841c0ed1ad121b8d389b09eaf1f7995b40b0383668f523cc09146
    githubToken: env:GITHUB_TOKEN
    prompt: Review the event and make the requested source changes.
    timeout: 10m
    maxOutputBytes: 1048576
```

Docker mode requires a running Docker-compatible engine and Docker CLI (Docker Desktop or Colima on macOS, Docker Engine on Linux). Colima containers reach the bridge through `host.lima.internal`; Docker Desktop and Linux use `host.docker.internal` (Linux maps it to the Docker host gateway). Docker mode requires `githubToken`; local mode can use the host Copilot login, or an optional configured `githubToken`. When configured, the token is resolved with the normal secret-reference syntax and passed as `GH_TOKEN` only to the per-attempt agent process; never place a literal token in checked-in configuration. The MCP endpoint is available only for the attempt lifetime and requires a random bearer token. ACP filesystem callbacks and terminal callbacks are disabled. The container is isolated from host files, but has unrestricted network egress in this feasibility configuration.

The `docker` runner (deploy jobs) accepts these isolation options:

- `dockerHost`: Docker daemon endpoint passed as `--host`, for example `tcp://docker-dind:2375`. Use a rootless Docker-in-Docker service so the bridge never mounts the host Docker socket.
- `allowedImages`: exact image names or `path.Match` patterns. Other images are rejected at startup.
- `owner`: label value (`events-bridge.owner`) on every container. Containers with the same owner on the same daemon are removed at startup, so each bridge instance needs its own owner.
- `mountDockerSocket` and `daemonSocket`: optionally mount a socket of the daemon host into the job as `/var/run/docker.sock`, for tools such as Testcontainers. `daemonSocket` is a path on the daemon host, not on the bridge host. Leave this off unless the job needs it.

Workspace paths containing commas or control characters are rejected, because they cannot be expressed safely in Docker `--mount` options.

For a local agent, configure its executable and optional ACP arguments. With Copilot CLI, the defaults are `copilot --acp --disable-builtin-mcps --deny-tool=read --deny-tool=write --deny-tool=shell --allow-tool=event-artifacts`; authenticate Copilot on the host beforehand. `command` may point to another ACP-compatible executable, and `args` replaces the defaults. This is process-level tool policy only: a local child process is not prevented by the OS from accessing files available to the host user. For a stronger filesystem boundary, use Docker mode.

```yaml
- type: acp
  options:
    mode: local
    command: copilot
    # Optional; when omitted, the restricted Copilot ACP arguments above are used.
    # args: [--acp, --disable-builtin-mcps, --deny-tool=read, --deny-tool=write, --deny-tool=shell, --allow-tool=event-artifacts]
    model: MAI Code 2 Flash
    prompt: Review the event and make the requested source changes.
    timeout: 10m
    maxOutputBytes: 1048576
```
