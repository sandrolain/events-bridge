# jwt connector

The JWT connector is a **runner**. It validates a token found in message metadata and adds verification state and token claims to metadata.

## Minimal configuration

```yaml
runners:
  - type: jwt
    options:
      jwksUrl: https://auth.example/.well-known/jwks.json
      issuer: https://auth.example/
      audience: events
```

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---:|---|---|
| `enabled` | bool | forced `true` | n/a | Runner enables validation during construction. |
| `tokenMetadataKey` | string | `authorization` | no | Input metadata key containing the token. |
| `tokenPrefix` | string | `Bearer ` | no | Prefix removed before validation; empty means none. |
| `jwksUrl` | string | empty | one of URL/file | JWKS endpoint URL. |
| `jwksFile` | string | empty | one of URL/file | Local JWKS JSON path; relative to process working directory. |
| `jwksRefreshInterval` | duration | `1h` | no | URL JWKS refresh interval; must be positive. |
| `issuer` | string | empty | yes | Expected `iss` claim. |
| `audience` | string | empty | yes | Expected `aud` claim. |
| `requiredClaims` | list of strings | empty | no | Claims that must exist. |
| `claimPrefix` | string | `eb-jwt-` | no | Prefix for output metadata keys. |
| `failOnError` | bool | `true` in runner | no | Return validation errors when true; otherwise continue marked unverified. |
| `allowedAlgorithms` | list of strings | RS256, RS384, RS512, ES256, ES384, ES512 | no | Permitted JWT signing algorithms. |
| `clockSkew` | duration | `60s` | no | Time-claim tolerance; cannot be negative. |

## Behavior

The runner reads metadata, extracts the configured token, removes the configured prefix, and validates the token against JWKS, issuer, audience, required claims, algorithm allowlist, and clock skew. On success it adds `<claimPrefix>verified: "true"` and each claim with a nonempty string representation as `<claimPrefix><claim-name>`. On failure, the default `failOnError: true` returns an error; settlement is determined by the bridge and runner policy. If disabled, it continues with `<claimPrefix>verified: "false"` and `<claimPrefix>error`.

## Security

Use asymmetric algorithms; the default allowlist is asymmetric. `jwksFile` is read from the local filesystem. This runner does not resolve JWT signing keys through `env:` or `file:` secret syntax.
