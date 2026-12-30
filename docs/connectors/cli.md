# cli connector

The CLI connector starts an external command as an event source, or invokes a command as a runner for each message. It provides a source and a runner.

## Examples

```yaml
source:
  type: cli
  options:
    command: ./producer
    format: json
runners:
  - type: cli
    options:
      command: ./transform
      format: json
```

## Source options

| Key | Type | Default | Required | Meaning |
|---|---|---|---|---|
| command | string | — | yes | Executable path/name. |
| timeout | duration | 5s | no | Shutdown wait bound. |
| args | []string | [] | no | Arguments passed directly. |
| env | map[string]string | inherited process env | no | Nonempty maps supply the entire child environment; an empty map inherits the parent environment. |
| format | string | evbf | no | `json`, `cbor`, or `evbf` stream encoding. |
| metadataKey | string | metadata | no | Metadata field name for JSON/CBOR. |
| dataKey | string | data | no | Payload field name for JSON/CBOR. |
| allowedCommands | []string | [] | no | Exact command allowlist; empty allows any command. |
| workDir | string | process cwd | no | Child working directory. |
| maxOutputBytes | int64 | 1048576 | no | Maximum framed message response size. |
| denyEnvVars | []string | [] | no | Reject matching configured `env` entries; inherited environment entries are unaffected. |
| useShell | bool | false | no | Permit shell interpreter usage and shell syntax. |

## Runner options

The runner accepts the same options as the source.

**Breaking change:** The `longRunning` runner option was removed. Configurations that set it no longer load. For a process that stays running between events, use the [plugin runner](plugin.md).

## Behavior

The source reads encoded messages from child file descriptor 3; stdout and stderr are logged. It has no ACK, NAK, or reply support. The runner runs the command once per message with the configured timeout, sends the encoded message to stdin, reads the result from fd 3, decodes it, and replaces the pipeline message. Encoding, process, timeout, and size-limit failures return errors. The source logs and skips decode errors. Command output logging is bounded.

### EVBF format

`evbf` is a binary encoding of one message: metadata and payload. Go programs can use the packages `sdk/cli` and `sdk/evbf`. A message is a frame with these parts, in order:

| Part | Encoding |
|---|---|
| Marker | The four bytes `EVBF` |
| Envelope length | Unsigned 32-bit integer, big-endian. At most 1048576 |
| Envelope | The fields below |
| Payload | The number of bytes given by the last envelope field. At most 10485760 |

In the envelope, a *varint* is an unsigned [base 128 varint](https://protobuf.dev/programming-guides/encoding/#varints), and a *string* is a varint length followed by that many bytes:

| Field | Encoding | Value in a message |
|---|---|---|
| Version | 1 byte | `2` |
| Type | 1 byte | `3` |
| Event ID | string | empty |
| Metadata | varint count, then a key string and a value string for each entry | the metadata |
| Method, path | 2 strings | empty |
| Query, headers | 2 maps: varint count, then for each entry a key string, a varint count and the value strings | empty |
| Request ID | string | empty |
| Status | varint | `0` |
| Payload length | varint | the length of the payload |

A field without a value is a single zero byte. A reader must refuse a frame with another version or type. In a stream, frames follow each other without a separator.

## Security

Commands are validated against an optional allowlist and dangerous shell characters are rejected. Shell use is disabled unless `useShell` is true. A nonempty `env` map supplies the entire child environment; `denyEnvVars` rejects matching configured entries and leaves inherited entries alone when `env` is empty. The framed response is limited by `maxOutputBytes`; per-message runner stdout and stderr share a separate fixed log budget.
