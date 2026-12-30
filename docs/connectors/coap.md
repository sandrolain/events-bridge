# coap connector

The CoAP connector provides a **source** that accepts a configured CoAP method and path, and a **runner** that sends a CoAP request to a configured endpoint.

## Minimal configuration

```yaml
source:
  type: coap
  options: {protocol: udp, address: "127.0.0.1:5683", path: "/events", method: POST}
runners:
  - type: coap
    options: {protocol: udp, address: "127.0.0.1:5683", path: "/events", method: POST}
```

## Source options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `protocol` | string | `udp` | no | `udp`, `tcp`, or `dtls`. |
| `address` | string | none | yes | Listen address. |
| `path` | string | none | yes | Exact accepted path. |
| `method` | string | none | yes | Exact accepted CoAP method name. |
| `timeout` | duration | `5s` | no | Settlement wait limit; must be positive. |
| `maxPayloadBytes` | int | `1152` | no | Request body byte limit, also for block-wise uploads, which stop at the block that passes it. `0` disables the limit: a client can then make the bridge use memory without a bound. |
| `pskIdentity` | string | empty | for DTLS PSK | DTLS pre-shared-key identity. |
| `psk` | string | empty | for DTLS PSK | DTLS pre-shared key. Accepts literal, `env:NAME`, or `file:/absolute/path`. |
| `tls.certFile` | string | empty | for DTLS certificate mode | Certificate path. |
| `tls.keyFile` | string | empty | for DTLS certificate mode | Private key path. |

## Runner options

The runner uses the same keys and types as the source, except `maxPayloadBytes` is not available. `address`, `path`, and `method` are required; `method` must be `GET`, `POST`, or `PUT`. `protocol`, timeout, and DTLS option defaults and requirements are the same.

## Behavior

The source emits the request body as payload and CoAP option names and values as metadata. `Content-Format` becomes a media type name only when the option is one byte; the message ID is the request token. Invalid method/path requests receive Method Not Allowed/Not Found. Oversize bodies receive Request Entity Too Large. ACK, NAK, and reply are supported; timeout returns Gateway Timeout, ACK without a reply returns Changed, and NAK returns Internal Server Error. A reply’s `Content-Type` metadata selects a known CoAP media type, defaulting to text/plain. Reply status metadata maps to CoAP classes: 4xx to Bad Request, 5xx to Internal Server Error, 202/204 to Changed, and other accepted statuses to Content.

The runner sends the current payload and uses metadata `Content-Type` to select request content format. Only 2.xx responses succeed; a nonempty response payload replaces the current payload. It adds `coap.status` and, when nonzero, `coap-content-format` reports the outgoing request content format. Network and non-2.xx responses return errors.

## Security

DTLS requires exactly one complete mode: `psk` plus `pskIdentity`, or `tls.certFile` plus `tls.keyFile`. The modes cannot be combined. Other `tls` keys of the shared TLS options are not supported and stop startup. `env:` reads an environment variable; `file:` requires an absolute path and trims file contents. PSK resolution is applied by the DTLS client/server setup.
