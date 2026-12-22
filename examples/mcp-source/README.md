# MCP source

This example serves two MCP tools over authenticated streamable HTTP. The
`reader` role can call `greet`; the `writer` role can call `reverse`. Each tool
runs through its matching JSONata runner and returns a JSON reply. No external
runner service is required.

Run these commands from the repository root. Start the token tool and bridge
in separate terminals:

```sh
task build
```

```sh
go run ./testers/tools/jwktool -host 127.0.0.1 -port 8091 -iss events-bridge-dev -aud events-bridge
```

```sh
EB_CONFIG_FILE_PATH=examples/mcp-source/config.yaml ./bin/events-bridge
```

Create a token with the matching JWKS key ID. `POST /generate` otherwise uses
a timestamp as the token `kid`, while the JWKS publishes `1`:

```sh
curl -sS -X POST http://127.0.0.1:8091/generate -H 'Content-Type: application/json' -d '{"kid":"1","claims":{"roles":["reader"]}}'
```

Set the returned token for the following requests:

```sh
TOKEN='<token returned by /generate>'
```

List the tools allowed to the reader:

```sh
curl -sS http://127.0.0.1:8090/mcp -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
```

Call `greet`:

```sh
curl -sS http://127.0.0.1:8090/mcp -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"greet","arguments":{"name":"Ada"}}}'
```

Claude Code can use the same bearer token:

```sh
claude mcp add --transport http mcp-source http://127.0.0.1:8090/mcp --header "Authorization: Bearer $TOKEN"
```

The commands above were checked against this configuration, except the Claude
Code one, which has not been run. The token stops working when it expires; get a
new one and register the server again.
