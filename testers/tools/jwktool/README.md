# JWK tool

`jwktool` creates development JWTs and serves a JWKS for local testing. It is
for development only: it generates or loads signing keys for test tokens and
does not provide a production token-issuing service. Bind it to loopback with
`-host 127.0.0.1` so its token-generation endpoint is not exposed to other
machines on the network. The default empty host keeps the existing behavior of
listening on all interfaces.

`POST /generate` defaults the token header `kid` to a timestamp, while the
JWKS publishes the configured `-kid` (default `1`). Send `{"kid":"1"}` in
the request body when using the default JWKS key.
