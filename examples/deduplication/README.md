## Event deduplication

Run a local NATS server, then:

```sh
EB_CONFIG_FILE_PATH=config.yaml ./bin/events-bridge
```

Publish the same event twice; the second copy is skipped:

```sh
nats pub events hello -H Nats-Msg-Id:1
nats pub events hello -H Nats-Msg-Id:1
```
