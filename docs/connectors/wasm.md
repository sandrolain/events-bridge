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
| timeout | duration | 5s | no | Per-message execution limit. |
| env | map[string]string | empty | no | Environment passed to the module. |
| args | []string | [] | no | Module arguments. |
| format | string | evbf | no | `json`, `cbor`, or `evbf` message format. |
| metadataKey | string | metadata | no | Metadata field name for JSON/CBOR. |
| dataKey | string | data | no | Data field name for JSON/CBOR. |
| maxMemoryPages | uint32 | 256 | no | Memory cap in 64 KiB pages; maximum 65536. |
| readOnlyMount | bool | true | no | Mount filesystem read-only when true. |
| allowedPaths | []string | [] | no | Relative path allowlist within mount; empty permits paths under the mount. |
| denyEnvVars | []string | [] | no | Environment names filtered before module startup. |

## Behavior

The module is compiled once and instantiated separately per message. The runner encodes the input using the selected format, executes the module, decodes its result, and updates the pipeline message. Execution, timeout, encoding, or decoding errors are returned. This runner does not settle source messages or reply.

## Security

WASM memory is capped by `maxMemoryPages`; filesystem access is mediated by the safe filesystem implementation and can be restricted with `allowedPaths`. Mounts are read-only by default and named environment variables can be filtered.

The module receives the encoded message on stdin and must write one encoded result to stdout. Module stderr is logged. Metadata and payload are carried according to `metadataKey` and `dataKey` for JSON/CBOR; EVBF uses its [binary format](cli.md#evbf-format).
