# filesystem connector

The filesystem connector batches watched directory changes as a source, publishes workspace files into immutable release directories as a runner, and snapshots a directory as a build source. Constructors: `NewSource`, `NewRunner`, and `NewBuildSource`.

## Examples

Source:

```yaml
source:
  type: filesystem
  options: {path: /var/data/inbox}
```

Runner:

```yaml
runners:
  - type: filesystem
    options: {publishPath: /var/www/site}
```

Build source (used by the [function runner](function.md) under `options.source`):

```yaml
runners:
  - type: function
    options:
      name: app
      source: {type: filesystem, options: {path: /opt/app/source}}
```

## Options

### Source

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `path` | string | — | yes | Directory to watch. |
| `include` | list of glob strings | empty | no | Keep matching relative paths. |
| `exclude` | list of glob strings | empty | no | Drop matching relative paths after include filtering. |
| `aggregateWindow` | duration | 100ms | no | Collect events before emitting a batch. |
| `emitInterval` | duration | 1s | no | Minimum interval between emitted batches. |
| `maxPaths` | int | 1000 | no | Maximum distinct paths per pending batch; positive. |

### Runner

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `publishPath` | string | — | yes | Absolute clean publication root. |
| `sourcePath` | string | `.` | no | Clean workspace-relative directory to publish. |
| `maxFiles` | int | 10000 | no | Maximum files copied per release. |
| `maxBytes` | int64 | 268435456 (256 MiB) | no | Maximum copied bytes per release. |
| `releaseName` | string | `commit` | no | What identifies a release: `commit` or `content`. See [Release names](#release-names). |
| `keepReleases` | int | 0 | no | Number of releases to keep, the active one included. `0` keeps all of them. See [Retention](#retention). |

### Build source

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `path` | string | — | yes | Absolute clean directory to snapshot. |
| `maxFiles` | int | 10000 | no | Maximum files in snapshot. |
| `maxBytes` | int64 | 268435456 (256 MiB) | no | Maximum snapshot bytes. |

## Behavior

The source watches only the configured directory and emits no data payload. Metadata contains `filesystem.event.batch` (JSON with `changes`, `incomplete`, `lostEvents`, and optional `incompleteReasons`), `filesystem.event.incomplete`, and `filesystem.event.lostEvents`. Each change has a relative slash-separated `path`, sorted operation names (`create`, `write`, `remove`, `rename`), and `aggregated` indicating repeated events. Paths are sorted in each batch. Backend errors/overflow, internal queue loss, or the path limit mark the batch incomplete; a path beyond `maxPaths` is not added. The source has no ACK, NAK, or reply support.

The runner requires an attached workspace and copies `sourcePath` into a staged release at `<publishPath>/releases/<release>`, then updates the active release pointer. An existing release directory is reused, not rewritten. Symlinks and non-regular workspace entries fail; file and byte limits apply.

The runner adds this metadata after a successful publication:

| Key | Meaning |
|---|---|
| `filesystem.publish.release` | Name of the release that is now active. |
| `filesystem.publish.path` | Its absolute path. |
| `filesystem.publish.changed` | `true` when the active release changed, `false` when it was already active. Use it in `ifExpr`, for example to notify only about new content. |

### Release names

With `releaseName: commit`, the name is `git.import.commit`, then `git.commit`. A selected commit value must be a full lowercase Git hash, otherwise publishing fails. Without a commit value the name is a UTC timestamp. A retry of the same commit reuses its release.

**A second build of the same commit is not published in this mode, even when its output differs.** Use `releaseName: content` when the output can change without a commit, for example when a scheduled build publishes posts whose date has passed.

With `releaseName: content`, the name is a SHA-256 of the relative paths and file contents. Commit metadata does not affect it. New output creates and activates a new release. Output that is already stored creates nothing, and only becomes active if it was not. The runner reads all the output each time to compute the name.

This mode saves space only if building the same source twice gives the same files. A build time printed in a page, or a tag written as both `DevOps` and `devops` in a Hugo site, makes every build different. To check a site, build it several times from one commit and compare:

```sh
for i in 1 2 3 4 5; do hugo --quiet --destination "/tmp/build-$i"; done
for i in 2 3 4 5; do diff -rq /tmp/build-1 "/tmp/build-$i"; done
```

No output from `diff` means that the builds are equal.

### Retention

With `keepReleases` above zero, each successful publication deletes the releases that were activated least recently, also when nothing changed. The active release always stays. With `keepReleases: 5`, the active release and four others remain.

Only directories in `releases` with a name that the runner generates are deleted: a commit hash, `release-<timestamp>` or `content-<hash>`. A deletion error is logged and does not fail the event.

- Let only one process write to a `publishPath`. Two processes could delete each other's releases.
- If you point `current` to an older release by hand, the next publication moves it again. To go back to an older version, revert the change in Git or stop the pipeline.

The build source snapshots the configured directory when called; it does not watch for changes. Source and destination paths may not overlap. The returned revision identifies the copied snapshot. The function runner reads the directory once after each start of the process that manages the function.

## Security

The build source path must be absolute, clean, and a real directory rather than a symlink. The runner requires an absolute clean publication root and a workspace-relative clean source path; it rejects symlinks in the copied tree. Copy limits bound runner and build-source work.
