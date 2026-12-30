# wasm connector

The WASM connector executes a WebAssembly module in a per-message sandbox. It provides a runner.

## Example

```yaml
runners:
  - type: wasm
    options:
      path: ./transform.wasm
      format: json
```

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---|---|---|
| path | string | — | yes | WASM module file. |
| mountPath | string | empty | no | Host directory exposed to the module. |
| timeout | duration | 5s | no | Per-message execution limit. A module still running at the limit is stopped and the event fails. |
| env | map[string]string | empty | no | Environment passed to the module. |
| args | []string | [] | no | Module arguments. |
| format | string | evbf | no | `json`, `cbor`, or `evbf` message format. |
| metadataKey | string | metadata | no | Metadata field name for JSON/CBOR. |
| dataKey | string | data | no | Data field name for JSON/CBOR. |
| maxMemoryPages | uint32 | 256 | no | Memory cap in 64 KiB pages; maximum 65536. |
| readOnlyMount | bool | true | no | Mount filesystem read-only when true. When false, the module can write inside the mount, or inside `allowedPaths` when set. |
| allowedPaths | []string | [] | no | Relative path allowlist within mount; empty permits paths under the mount. With `readOnlyMount: false`, each entry must be an existing directory. |
| denyEnvVars | []string | [] | no | Environment names filtered before module startup. |
| maxOutputBytes | integer | 10485760 | no | Maximum stdout bytes per message. A larger output fails the event with an error that names this limit. |

## Behavior

The module is compiled once and instantiated separately per message. A timed-out module does not affect later messages. The runner encodes the input using the selected format, executes the module, decodes its result, and updates the pipeline message. Execution, timeout, encoding, or decoding errors are returned. This runner does not settle source messages or reply.

## Security

WASM memory is capped by `maxMemoryPages`; stdout is capped by `maxOutputBytes`. Filesystem access can be restricted with `allowedPaths`. Mounts are read-only by default. With `readOnlyMount: false`, relative paths cannot leave the mount, but symbolic links already present in the mount are followed. Named environment variables can be filtered.

The module receives the encoded message on stdin and must write one encoded result to stdout. Module stderr is logged; a line longer than 64 KiB is logged in parts. Metadata and payload are carried according to `metadataKey` and `dataKey` for JSON/CBOR; EVBF uses its [binary format](cli.md#evbf-format).
