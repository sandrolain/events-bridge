# http connector

The HTTP connector provides a **source** for inbound requests and a **runner** for outbound requests. The source admits configured routes and can return a pipeline reply as the HTTP response.

## Minimal configuration

```yaml
source:
  type: http
  options: {address: ":8080", path: "/events", method: POST}
runners:
  - type: http
    options: {url: https://example.test/events}
```

## Source options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `address` | string | none | yes | TCP listen address. |
| `method` | string | empty | no | Legacy single method admission filter. |
| `path` | string | empty | no | Legacy single path admission filter. |
| `routes[]` | list of objects | empty | no | Route rules; cannot combine with legacy method/path. |
| `routes[].method` | string | none | for each route | Valid HTTP method token. |
| `routes[].path` | string | none | for each route | Absolute path pattern without query or fragment. |
| `timeout` | duration | `5s` | no | Request settlement limit. |
| `tls.enabled` | bool | `false` | when other `tls` options are set | Enable server TLS. Other options without `true` stop startup. |
| `tls.certFile` | string | empty | with TLS | Server certificate path. |
| `tls.keyFile` | string | empty | with TLS | Server key path. |
| `tls.caCertFile` | string | empty | no | Client CA PEM path. |
| `tls.clientAuth` | string | `NoClientCert` | no | Client certificate policy enum. |
| `tls.minVersion` | string | `1.2` | no | Minimum TLS version (`1.0`–`1.3`). |
| `tls.insecureSkipVerify` | bool | `false` | no | Client-side TLS option; unused by source. |
| `tls.serverName` | string | empty | no | Client-side TLS option; unused by source. |
| `maxBodyBytes` | int64 | `10485760` | no | Body and aggregate multipart file limit in bytes; positive. |
| `requestHeaders` | list of strings | empty | no | Header names copied into typed HTTP request input. |
| `maxHeaderBytes` | int | `65536` | no | Request line and header byte limit; positive. |
| `maxResponseBytes` | int64 | `10485760` | no | Combined response header and body limit; positive. |
| `maxConcurrentRequests` | int | `128` | no | Admitted pipeline requests; positive. |
| `maxConnections` | int | `1024` | no | Open connections, including idle ones; positive. Never lower than `maxConcurrentRequests` plus one. Each can hold a body of up to `maxBodyBytes` in memory. |
| `readTimeout` | duration | `30s` | no | Limit to receive a whole request; positive. A slower request gets 408. |
| `writeTimeout` | duration | `30s` | no | Limit to send a response; positive. |
| `idleTimeout` | duration | `60s` | no | Wait for the next request on an open connection; positive. |
| `acceptMultipartFiles` | bool | `false` | no | Materialize multipart file parts in the event workspace. |
| `auth.enabled` | bool | `false` | when `auth` is configured | Enable basic, bearer, or API-key authentication. Other `auth` credentials without `true` stop startup. |
| `auth.type` | string | empty | when enabled | `basic`, `bearer`, or `apikey`. |
| `auth.tokens` | list of strings | empty | bearer/apikey | Accepted tokens. |
| `auth.username`, `auth.password` | string | empty | basic | Basic credentials. |
| `auth.headerName` | string | `X-API-Key` | no | API-key request header. |
| `rateLimit.enabled` | bool | `true` | no | Enable token-bucket rate limit. |
| `rateLimit.requestsPerSecond` | float | `100` | no | Refill rate; positive. |
| `rateLimit.burst` | int | `10` | no | Burst capacity; positive. |
| `jwt.*` | shared JWT options | see below | no | Optional JWT request authentication and claim enrichment. |
| `signature.scheme` | string | none | when set | `standard`, `github`, or `stripe`. |
| `signature.secrets` | list of strings | none | when set | One or more signing secrets. |
| `signature.tolerance` | duration | `5m` when omitted or zero | no | Timestamp tolerance; negative values are rejected. |

JWT nested options (each under `jwt.`):

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `enabled` | bool | `false` | no | Enable JWT validation. |
| `tokenMetadataKey` | string | `authorization` | no | Metadata key containing token. |
| `tokenPrefix` | string | `Bearer ` | no | Token prefix removed before validation. |
| `jwksUrl` | string | empty | URL or file | JWKS endpoint URL. |
| `jwksFile` | string | empty | URL or file | Local JWKS JSON path. |
| `jwksRefreshInterval` | duration | `1h` | no | Refresh interval for URL source. |
| `issuer` | string | empty | when enabled | Expected issuer. |
| `audience` | string | empty | when enabled | Expected audience. |
| `requiredClaims` | list of strings | empty | no | Claims required in token. |
| `claimPrefix` | string | `eb-jwt-` | no | Prefix for claim metadata. |
| `allowedAlgorithms` | list of strings | RS256/384/512, ES256/384/512 | no | Permitted signing algorithms. |
| `clockSkew` | duration | `60s` | no | Time-claim tolerance. |

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `method` | string | `POST` | no | `GET`, `POST`, `PUT`, `DELETE`, `PATCH`, `HEAD`, or `OPTIONS`. |
| `url` | string | none | yes | Destination URL. |
| `headers` | map of strings | empty | no | Configured request headers. |
| `timeout` | duration | `5s` | no | Request timeout; positive. |
| `tls.*` | shared TLS options | disabled | no | Client TLS options as described above. |
| `filePath` | string | empty | no | If set, read request body from this workspace file; response does not replace payload. |
| `forwardMetadata` | list of strings | omitted | no | Omitted forwards all eligible metadata keys; `[]` forwards none; a nonempty list selects keys. |
| `forwardSensitiveMetadata` | bool | `false` | no | Allow credential metadata to be sent as headers. |
| `maxResponseBytes` | int | `10485760` | no | Response body limit in bytes, as received; positive. Headers are not counted. |
| `retryStatusCodes` | list of strings | omitted | with `retry.maxElapsed` | Statuses worth a retry, as codes (`"429"`) or ranges (`"500-599"`), from 300 to 599. Omitted: every failure can be retried. |

## Behavior

The source copies request headers into lowercase metadata (excluding trace headers), and adds `method` and `path`. It preserves W3C trace context separately. Optional auth accepts configured Basic credentials, bearer tokens, or API keys; JWT and signature verification are additional configured checks. When JWT is enabled, unverified requests receive 401. ACK returns success, NAK returns a failure response, and reply supplies response body/status/headers; the source advertises ACK, NAK, and reply. ACK without reply returns 202; NAK/error returns 500; timeout returns 504. Admission rejects unmatched routes/methods, oversized headers/body, excess concurrency, and rate-limit violations. Multipart parts are accepted as source files only when `acceptMultipartFiles` is true; each file and the combined files are bounded by `maxBodyBytes`.

The runner sends the current payload (or `filePath`) as the body, configured headers, selected metadata, and W3C trace headers. Omitted `forwardMetadata` forwards all eligible keys; an explicit empty list forwards none. Sensitive credential metadata is excluded unless `forwardSensitiveMetadata` is true; `set-cookie` and `x-api-key` are excluded by default. A 2xx response succeeds, response headers are merged into lowercase metadata, and `http.status` is added. Non-2xx responses fail; response status/header metadata is also added on file publication failures. In memory mode response body replaces payload; file mode leaves payload unchanged. Network errors and non-2xx statuses return errors.

A runner response body larger than `maxResponseBytes` returns an error and leaves the payload unchanged. This also applies with `filePath`, where the response status and headers are still added to metadata. The destination has already received the request, so a retry policy sends it again.

With `retryStatusCodes`, a failed status outside the list is a permanent error: it is not retried, and the failure record says `permanent`. `[]` makes every failed status permanent. A response body over the limit is also permanent, unless its status is listed. Network errors and timeouts can always be retried. For a listed status, the runner reads the `Retry-After` header, in seconds or as a date, and the next retry waits at least that long, up to `retry.maxDelay` (default `5s`). `["408", "429", "500-599"]` suits most destinations. Add `"404"` or `"401"` if the destination answers so during its own deployment.

For source replies, plain reply data becomes the response body and optional `reply.status` selects the HTTP status; the default is 200 with a body or 204 without one. Reply headers are applied only to an explicit HTTP response.

## Security

HTTP auth usernames, passwords, and tokens accept literal values, `env:NAME`, or `file:/absolute/path`; file contents are trimmed. TLS file paths are local paths. JWT claims are added with the configured `claimPrefix`. HTTP auth credentials and signature secrets support literal, `env:NAME`, or `file:/absolute/path` values. File contents are trimmed. Standard webhook secrets must be base64 (optionally prefixed `whsec_`); verification uses HMAC-SHA256. Signature headers are scheme-specific: `webhook-signature`, `x-hub-signature-256`, or `stripe-signature`.
