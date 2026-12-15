# CLI function example

This example runs with the events-bridge CLI runner, using the SDK in `sdk/cli`.

Runner configuration:

```yaml
runners:
  - type: cli
    command: go
    args: ["run", "./examples/cli-function"]
    format: json
    timeout: 10s
```

The runner writes the message to standard input and reads the result from file descriptor 3.
Standard output and standard error are logged, not decoded. Build the program once with
`go build -o cli-function ./examples/cli-function` and set `command` to the binary for lower latency.
