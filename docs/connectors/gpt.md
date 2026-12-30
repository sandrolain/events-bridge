# gpt connector

`gpt` sends the event and a configured prompt to an OpenAI-compatible chat completion API, then replaces the event payload with the first choice's text. It is a runner (`NewRunner`); it is not a source, service, or build source.

The [compatibility policy](../compatibility.md) does not cover this connector: its options, metadata keys and behaviour can change in a minor version, because the remote API changes quickly.

## Minimal configuration

```yaml
runners:
  - type: gpt
    options:
      apiUrl: https://api.openai.com/v1
      apiKey: env:OPENAI_API_KEY
      model: gpt-4o-mini
      prompt: "Summarize this event:"
```

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `apiUrl` | string | — | yes | OpenAI-compatible API base URL. |
| `apiKey` | string | — | yes | API key; accepts literal, `env:NAME`, or `file:/absolute/path`. |
| `prompt` | string | — | yes | User prompt sent with the serialized event. |
| `model` | string | — | yes | Chat completion model identifier. |
| `maxTokens` | int | 0 | no | Maximum completion token setting passed to the API. |
| `timeout` | duration | `10s` | no | Request deadline. |
| `tls` | object | disabled | no | Client TLS settings below. |
| `tls.enabled` | bool | false | when other `tls` options are set | Enable custom TLS configuration. Other options without `true` stop startup. |
| `tls.certFile` | string | empty | no | Client certificate PEM for mutual TLS; pair with `keyFile`. |
| `tls.keyFile` | string | empty | no | Client private key PEM; pair with `certFile`. |
| `tls.caCertFile` | string | empty | no | CA PEM used to verify the server. |
| `tls.clientAuth` | string | `NoClientCert` | no | Server-side client-auth setting; not used by this client. |
| `tls.minVersion` | string | `1.2` | no | Minimum TLS version: `1.0`, `1.1`, `1.2`, or `1.3`. |
| `tls.insecureSkipVerify` | bool | false | no | Skip server certificate verification. |
| `tls.serverName` | string | empty | no | TLS hostname override. |
| `retries` | int | `2` | no | Retries for transient API failures (429/5xx). |
| `retryBackoff` | duration | `250ms` | no | Initial retry backoff. |
| `logPrompt` | bool | false | no | Log full prompt and response content instead of lengths. |

## Behavior

The runner serializes the message data and metadata as JSON and sends it alongside the prompt in a user chat message. Credential metadata (`authorization`, `proxy-authorization`, `cookie`, and any credential header the source configures) is left out of the request. It uses the first response choice; no choices is an error. Payload becomes the choice content. Metadata set by earlier runners is kept, then `gpt_model`, `gpt_finish_reason` (when present), and `gpt_created` (when nonzero) are added. Request failures, timeout, encoding failures, and empty choices return errors. This is a runner and does not ACK, NAK, or reply directly.

## Security

API keys are resolved at startup. `file:` secret paths must be absolute; file contents are trimmed. TLS verification is enabled by default when TLS is enabled; `insecureSkipVerify` disables certificate verification. Full prompt and response content are logged only when `logPrompt` is true.
