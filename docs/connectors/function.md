# function connector

The function connector builds a Go or TypeScript function from a build source and invokes the resulting release for pipeline messages. It provides a runner; its nested `source` is a build source.

## Example

```yaml
runners:
  - type: function
    options:
      source:
        type: filesystem
        options:
          path: /srv/function
      runtime: go
      releasePath: /var/lib/events-bridge/releases
```

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---|---|---|
| source | BuildSourceConfig | — | yes | Nested build source (`type` and `options`). |
| runtime | string | — | yes | `go` or `typescript`. |
| releasePath | string | — | yes | Absolute, clean persistent release store directory. |
| typescriptEntryPoint | string | empty | required for TypeScript | Explicit workspace-relative TypeScript entry point. |
| buildTimeout | duration | 5m | no | Build time limit. |
| invokeTimeout | duration | 30s | no | Invocation time limit. |
| buildSandbox.mode | string | process | no | `process` or `container`. |
| buildSandbox.engine | string | docker | no | `docker` or `podman` for container mode. |
| buildSandbox.binary | string | engine executable | no | Explicit container engine binary. |
| buildSandbox.images | map[string]string | empty | container mode requires runtime image | Toolchain image by runtime. |
| memoryLimit | int64 | 0 (unlimited) | no | Invocation address-space cap in bytes; Linux only. |
| cpuTime | duration | 0 (unlimited) | no | Invocation CPU-time cap; Linux only. |
| pollInterval | duration | 1m | no | Check interval for source changes. |
| maxBuildOutputBytes | int64 | 1048576 | no | Build log output cap. |
| maxSourceFiles | int | 10000 | no | Build source file limit. |
| maxSourceBytes | int64 | 268435456 | no | Build source total byte limit. |
| maxEnvelopeBytes | int64 | 1048576 | no | Invocation envelope limit. |
| maxBodyBytes | int64 | 10485760 | no | Invocation body limit. |
| maxFrameBytes | int64 | 11534344 | no | Total invocation frame limit. |
| captureOutput | bool | false | no | Capture invocation output. |
| buildEnvironment | map[string]string | empty | no | Environment for build commands. |
| environment | map[string]string | empty | no | Environment for function invocation. |

## Filesystem build source options

When `source.type` is `filesystem`, its options are:

| Key | Type | Default | Required | Meaning |
|---|---|---|---|---|
| path | string | — | yes | Absolute, clean source directory path. |
| maxFiles | int | 10000 | no | Snapshot file count limit. |
| maxBytes | int64 | 268435456 | no | Snapshot total byte limit. |

## Behavior

Git sources are polled for revision changes; other build sources are built at startup only. A source snapshot is built at startup and when polling detects a Git source revision change. Failed refreshes retain an existing active release, including a failed startup refresh when one already exists. The selected runtime builds a release; each message is framed, invoked, and its response applied to the pipeline message. Build and invocation failures, malformed frames, and exceeded limits surface as errors. This connector is a runner and does not settle source messages or reply.

## Security

Process mode runs toolchains on the host. Container mode isolates build steps; dependency fetch may use network, while compilation runs without network, with resource caps. Source snapshots and build output are bounded by the configured limits. Invocation memory and CPU limits are only applied on Linux.

Git build source options (`source.type: git`) are also supported:

| Key | Type | Default | Required | Meaning |
|---|---|---|---|---|
| repositoryPath | string | — | yes | Absolute clean local repository path. |
| remoteUrl | string | — | yes | Canonical Git remote URL. |
| remote | string | origin | no | Remote name. |
| branch | string | — | yes | Branch to snapshot. |
| subdir | string | repository root | no | Clean relative path within repository. |
| username | string | empty | with password | HTTP authentication username. |
| password | string | empty | with username | HTTP password; supports `env:` and absolute `file:` secret references. |
| sshKeyFile | string | empty | no | SSH private key path. |
| sshKeyPassphrase | string | empty | no | SSH key passphrase; supports `env:` and absolute `file:` references. |
| sshKnownHostsFile | string | empty | no | Known-hosts file for SSH authentication. |
| maxFiles | int | 20000 | no | Snapshot file count limit. |
| maxBytes | int64 | 268435456 | no | Snapshot total byte limit. |
