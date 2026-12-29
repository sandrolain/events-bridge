# grpc connector

The gRPC connector is a **source**. It listens for `SendEvent` calls using the EventBridge protobuf service and turns each event into a pipeline message.

## Minimal configuration

```yaml
source:
  type: grpc
  options: {}
```

## Source options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `address` | string | `127.0.0.1:50051` | no | TCP listen address. |
| `tls.enabled` | bool | `false` | when other `tls` options are set | Enable server TLS. Other options without `true` stop startup. |
| `tls.certFile` | string | empty | with enabled TLS | PEM server certificate path. |
| `tls.keyFile` | string | empty | with enabled TLS | PEM server private key path. |
| `tls.caCertFile` | string | empty | no | CA PEM path; when set, configures client certificate verification according to `clientAuth`. |
| `tls.clientAuth` | string | `NoClientCert` | no | `NoClientCert`, `RequestClientCert`, `RequireAnyClientCert`, `VerifyClientCertIfGiven`, or `RequireAndVerifyClientCert`. |
| `tls.minVersion` | string | `1.2` | no | Minimum TLS version: `1.0`, `1.1`, `1.2`, or `1.3`. |
| `tls.insecureSkipVerify` | bool | `false` | no | Client-side setting; this source uses server TLS. |
| `tls.serverName` | string | empty | no | Client-side server name; not used by this source. |
| `maxConcurrentStreams` | uint32 | `100` | no | Maximum concurrent streams per connection. |
| `maxReceiveMessageBytes` | int | `4194304` | no | Maximum received and sent gRPC message size in bytes; must be positive. |

## Behavior

Each protobuf `EventMessage` supplies `uuid`, `data`, `metadata`, `traceparent`, and `tracestate`. The UUID becomes the source message ID, data is the payload, and metadata is copied except W3C trace headers. The two trace fields form the W3C trace context.

The caller can use `SendEvent` or `StreamEvents`. Each `StreamEvents` event waits for settlement, then the stream returns one aggregate response. ACK returns `success: true`; NAK returns `success: false` with “message was not acknowledged”. A reply also returns success, but the reply body is not included in the gRPC response. Cancellation returns a response with `context canceled`. The source advertises ACK, NAK, and reply support.

## Security

With TLS disabled, a non-loopback listener logs a warning because reachable hosts can submit events. Server TLS requires both certificate and key files. TLS files are read from local paths; secret resolution is not applied to these paths.
