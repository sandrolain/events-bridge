# git connector

The Git connector polls a remote branch and emits commit file changes as a source, imports an allowed repository revision into the attached workspace as a runner, and snapshots a remote branch as a build source. Constructors: `NewSource`, `NewRunner`, and `NewBuildSource`.

## Examples

Source:

```yaml
source:
  type: git
  options:
    path: /var/lib/events-bridge/repo
    remoteUrl: https://git.example/app.git
    branch: main
```

Runner:

```yaml
runners:
  - type: git
    options:
      allowedRepositories: [https://git.example/app.git]
      referenceFrom: metadata
      uriPath: git.url
```

Build source (used by the [function runner](function.md) under `options.source`):

```yaml
runners:
  - type: function
    options:
      name: app
      source:
        type: git
        options:
          remoteUrl: https://git.example/app.git
          branch: main
```

## Options

### Source

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `repositoryId` | string | empty | no | Repository identity added to event metadata. |
| `path` | string | — | yes | Local repository working path. |
| `remoteUrl` | string | — | yes | Remote URL. |
| `remote` | string | `origin` | no | Remote name. |
| `branch` | string | — | yes | Branch to monitor. |
| `username` | string | empty | no | HTTPS authentication username. |
| `password` | string | empty | no | HTTPS password; supports secret references. |
| `subdir` | string | empty | no | Limit reported changes to a repository subdirectory. |
| `pollInterval` | duration | 10s | no | Poll cadence; zero disables repeated polling after initial check. |
| `sshKeyFile` | string | empty | no | SSH private key path. |
| `sshKeyPassphrase` | string | empty | no | SSH key passphrase; supports secret references. |
| `sshKnownHostsFile` | string | empty | no | Known-hosts file for SSH host verification. |
| `timeout` | duration | 10m | no | Limit for one clone or fetch. |
| `strictBranchValidation` | bool | true | no | Restrict branch name characters. |

### Runner

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `referenceFrom` | string | `metadata` | no | `metadata` or `payload`; selects where reference values are read. |
| `uriPath` | string | empty | no | Path to a Git URI value in selected metadata/payload. |
| `repositoryPath` | string | empty | conditional | Path to repository value when not using `uriPath`. |
| `refPath` | string | empty | conditional | Path to branch/ref value when not using `uriPath`. |
| `allowedRepositories` | list of strings | — | yes | Canonical repository URLs allowed for import. |
| `destination` | string | `.` | no | Workspace-relative import destination. |
| `maxBytes` | int64 | 134217728 (128 MiB) | no | Maximum imported tree bytes. |
| `overwrite` | bool | false | no | Permit overwriting destination files. |
| `username` | string | empty | no | HTTP authentication username. |
| `password` | string | empty | no | HTTP password. |
| `sshKeyFile` | string | empty | no | SSH private key path. |
| `sshKeyPassphrase` | string | empty | no | SSH key passphrase. |
| `sshKnownHostsFile` | string | empty | no | SSH known-hosts file. |
| `timeout` | duration | 10m | no | Limit for one clone or fetch. |

### Build source

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `repositoryPath` | string | — | yes | Absolute clean local repository cache path. The function runner chooses it when it is omitted. |
| `remoteUrl` | string | — | yes | Canonical repository URL. |
| `remote` | string | `origin` | no | Remote name. |
| `branch` | string | — | yes | Branch to snapshot. |
| `subdir` | string | empty | no | Clean repository-relative subdirectory. |
| `username` | string | empty | no | HTTP authentication username. |
| `password` | string | empty | no | HTTP password. |
| `sshKeyFile` | string | empty | no | SSH private key path. |
| `sshKeyPassphrase` | string | empty | no | SSH private key passphrase. |
| `sshKnownHostsFile` | string | empty | no | SSH known-hosts file. |
| `timeout` | duration | 10m | no | Limit for one clone or fetch. |
| `maxFiles` | int | 20000 | no | Maximum snapshot file count. |
| `maxBytes` | int64 | 268435456 (256 MiB) | no | Maximum snapshot bytes. |

## Behavior

The source checks the configured branch immediately, then polls at `pollInterval`. Events encode commit changes as JSON. Metadata may contain `git.repository`, `git.commit`, and sanitized `git.url`; the commit hash is the message ID. ACK, NAK, and reply are no-ops. The source reports no settlement capabilities. Change-fetch errors are logged; later polling can try again.

The runner reads a repository/ref pair from metadata or JSON payload, either using `uriPath` or the two configured paths. It canonicalizes the repository URL, requires an exact match in `allowedRepositories`, clones it, resolves the requested ref, and imports the tree into the attached workspace. On success it adds `git.import.repository` and `git.import.commit` metadata. Missing references, disallowed repositories, clone/ref errors, workspace errors, or import limits return errors.

The build source fetches the configured branch and materializes its tree (or `subdir`) into an empty destination directory. It returns the commit hash as the snapshot revision and supports revision polling. Snapshot file and byte limits apply. A `file://` URL needs the `git` program, which the service image does not contain.

## Security

The source resolves configured `password` and `sshKeyPassphrase` values through the shared secret resolver, which supports `env:NAME` and `file:/absolute/path`. The runner and build source use the same auth helper. Source credential fields from protected configuration. Git runner imports are limited to `allowedRepositories`; branch names reject traversal and dangerous characters. Build source accepts either HTTP credentials or SSH credentials, not both, and SSH options require `sshKeyFile`. Configure `sshKnownHostsFile` for SSH host verification. HTTPS certificates are always verified.
