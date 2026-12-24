# mcp connector

The MCP connector is a **source**. It serves stateless Streamable HTTP MCP tools; each tool call becomes a pipeline event and its reply becomes the MCP tool result.

## Minimal configuration

```yaml
source:
  type: mcp
  reply: true
  options:
    jwt:
      enabled: true
      jwksUrl: https://auth.example/.well-known/jwks.json
      issuer: https://auth.example/
      audience: events
    tools:
      - name: process_event
        inputSchema: {type: object, properties: {value: {type: string}}}
        allowIf: "true"
```

## Source options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `address` | string | `127.0.0.1:8090` | no | TCP listen address. |
| `path` | string | `/mcp` | no | Absolute HTTP path, without query or fragment. |
| `timeout` | duration | `30s` | no | Request and pipeline-call limit; must be positive. |
| `tls.enabled` | bool | `false` | no | Enable server TLS. |
| `tls.certFile` | string | empty | when TLS enabled | Server certificate path. |
| `tls.keyFile` | string | empty | when TLS enabled | Server private key path. |
| `tls.caCertFile` | string | empty | no | Client CA file. |
| `tls.clientAuth` | string | `NoClientCert` | no | TLS client authentication mode. |
| `tls.minVersion` | string | `1.2` | no | TLS minimum version. |
| `tls.insecureSkipVerify` | bool | `false` | no | Client-side TLS setting; unused by server. |
| `tls.serverName` | string | empty | no | Client-side TLS setting; unused by server. |
| `maxBodySize` | int64 | `4194304` | no | MCP HTTP request body limit in bytes. |
| `maxConcurrentRequests` | int | `128` | no | Concurrent HTTP request and call limit. |
| `jwt.enabled` | bool | `false` | must be true | Enable JWT validation. |
| `jwt.tokenMetadataKey` | string | `authorization` | no | Shared validator token metadata key; HTTP handler requires Authorization Bearer header. |
| `jwt.tokenPrefix` | string | `Bearer ` | no | Shared validator token prefix. |
| `jwt.jwksUrl` | string | empty | URL or file | JWKS endpoint. |
| `jwt.jwksFile` | string | empty | URL or file | Local JWKS JSON path. |
| `jwt.jwksRefreshInterval` | duration | `1h` | no | URL JWKS refresh interval. |
| `jwt.issuer` | string | empty | yes | Expected issuer. |
| `jwt.audience` | string | empty | yes | Expected audience. |
| `jwt.requiredClaims` | list of strings | empty | no | Required claim names. |
| `jwt.claimPrefix` | string | `eb-jwt-` | no | Shared validator claim metadata prefix; MCP does not add claim metadata to pipeline calls. |
| `jwt.failOnError` | bool | `false` | no | Shared validator option; MCP rejects invalid tokens regardless. |
| `jwt.allowedAlgorithms` | list of strings | RS256/384/512, ES256/384/512 | no | Permitted signing algorithms. |
| `jwt.clockSkew` | duration | `60s` | no | Time-claim tolerance. |
| `tools` | list | none | yes | At least one tool definition. |
| `tools[].name` | string | none | yes | Unique, nonempty tool name. |
| `tools[].description` | string | empty | no | Tool description exposed to MCP clients. |
| `tools[].inputSchema` | object | none | yes | JSON Schema object; schema type must be `object`. |
| `tools[].outputSchema` | object | absent | no | Optional JSON Schema for successful reply validation. |
| `tools[].allowIf` | expression string | empty | no | Boolean expression over `claims`; empty means the tool is hidden. |

The source requires either `jwt.jwksUrl` or `jwt.jwksFile`, plus issuer and audience. Although the shared validator exposes `tokenMetadataKey`, `tokenPrefix`, `claimPrefix`, and `failOnError`, MCP authentication uses the HTTP Authorization Bearer header, rejects failures, and does not add JWT claim metadata to pipeline calls.

## Behavior

Requests must target the configured path and include a bearer JWT. JWTs over 16 KiB, malformed compact tokens, invalid tokens, or tokens without a nonempty `sub` are rejected with 401. Calls are admitted with bounded concurrency; saturation returns 503. Each exposed tool call emits JSON arguments as payload (empty arguments become `{}`), with metadata `mcp.tool` and `mcp.client` (the subject). IDs are random 16-byte values encoded as hex. Plain-text pipeline replies are accepted; a successful reply must be valid JSON when the tool has an `outputSchema`.

Tools with `allowIf` are visible only when the expression evaluates to boolean true against the token claims; expression errors hide the tool. Input arguments are validated against `inputSchema`. Pipeline NAK, missing reply, timeout, or shutdown returns an MCP tool error. Successful replies are checked against `outputSchema` when configured. Reply status at least 400 sets MCP `isError`; JSON replies are also returned as structured content. The source supports ACK, NAK, and reply. Calls are bounded by `timeout`; HTTP headers have fixed server limits (16 KiB), and MCP body size uses `maxBodySize`.

## Security

TLS is optional and server-side. The JWT validator uses the shared JWT settings above. Tool visibility expressions are evaluated against validated claims; missing claims can make comparisons such as `claims.missing != "x"` true, so write predicates deliberately. Per-caller tool lists are private and are rebuilt per request.
