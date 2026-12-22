# CLI examples

This directory shows a CLI runner program that uses the SDK in `sdk/cli`.

Runner configuration:

```yaml
runners:
  - type: cli
    options:
      command: go
      args: ["run", "./examples/cli-function"]
      format: evbf
      timeout: 10s
```

The runner writes the message to standard input and reads the result from file descriptor 3.
Standard output and standard error are logged, not decoded. Build the program once with
`go build -o cli-function ./examples/cli-function` and set `command` to the binary for lower latency.

A CLI source uses the same protocol in reverse: the program calls `cli.Emit` once per message on
file descriptor 3, and standard output stays free for logs. Set `format: evbf` on the source too.
