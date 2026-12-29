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

### Build source

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `path` | string | — | yes | Absolute clean directory to snapshot. |
| `maxFiles` | int | 10000 | no | Maximum files in snapshot. |
| `maxBytes` | int64 | 268435456 (256 MiB) | no | Maximum snapshot bytes. |

## Behavior

The source watches only the configured directory and emits no data payload. Metadata contains `filesystem.event.batch` (JSON with `changes`, `incomplete`, `lostEvents`, and optional `incompleteReasons`), `filesystem.event.incomplete`, and `filesystem.event.lostEvents`. Each change has a relative slash-separated `path`, sorted operation names (`create`, `write`, `remove`, `rename`), and `aggregated` indicating repeated events. Paths are sorted in each batch. Backend errors/overflow, internal queue loss, or the path limit mark the batch incomplete; a path beyond `maxPaths` is not added. The source has no ACK, NAK, or reply support.

The runner requires an attached workspace and copies `sourcePath` into a staged release at `<publishPath>/releases/<release>`, then updates the active release pointer. It names a release from `git.import.commit`, then `git.commit`, if present; a selected commit value must be a full lowercase Git hash, otherwise publishing fails. Without a commit value it uses a UTC timestamp. It adds `filesystem.publish.release` and `filesystem.publish.path` metadata. Existing release directories are reused. Symlinks and non-regular workspace entries fail; file and byte limits apply.

The build source snapshots the configured directory when called; it does not watch for changes. Source and destination paths may not overlap. The returned revision identifies the copied snapshot. The function runner reads the directory once after each start of the process that manages the function.

## Security

The build source path must be absolute, clean, and a real directory rather than a symlink. The runner requires an absolute clean publication root and a workspace-relative clean source path; it rejects symlinks in the copied tree. Copy limits bound runner and build-source work.
