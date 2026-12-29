# External plugin example

This example is a separate Go module that uses the public plugin SDK. It emits
JSON events, handles ACK and NAK calls, and upper-cases events as a runner.

Build the plugin and bridge:

```sh
go build -C examples/external-plugin -o ../../bin/external-plugin .
task build
```

Run the bridge from the repository root:

```sh
EB_CONFIG_FILE_PATH=examples/external-plugin/config.yaml ./bin/events-bridge
```

For use outside this repository, remove the local `replace` directive from
`go.mod` and require a released `github.com/sandrolain/events-bridge` version.
See [plugin connector configuration](../../docs/connectors/plugin.md).
