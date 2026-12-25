# Multiple supervised pipelines

This configuration runs two scheduler pipelines concurrently in one process.
The `orders` pipeline overrides the shared restart policy with a limit of three
restarts per 10-minute window. Both pipelines appear in the same dashboard.

Validate the configuration and run the bridge from the repository root:

```sh
./bin/events-bridge --validate --config-file-path examples/multiple-pipelines/config.yaml
EB_CONFIG_FILE_PATH=examples/multiple-pipelines/config.yaml ./bin/events-bridge
```

The dashboard listens on `127.0.0.1:8081`.
