## Schema validation

The `jsonschema` runner validates a JSON payload against [`order.schema.json`](order.schema.json). Each configuration handles an invalid event in a different way. Run from the repository root after `task build`; the schema path is relative to the working directory.

| Configuration | `onInvalid` | Result for an invalid event |
| --- | --- | --- |
| [`dead-letter.yaml`](dead-letter.yaml) | `fail` (default) | The event fails and the failure record goes to `onFailure` |
| [`drop.yaml`](drop.yaml) | `mark` | `filterExpr` acknowledges and drops it |
| [`reply.yaml`](reply.yaml) | `mark` | The HTTP client receives 422 and later runners are skipped |

```bash
EB_CONFIG_FILE_PATH=examples/schema-validation/reply.yaml ./bin/events-bridge
```

```bash
curl -i -X POST http://127.0.0.1:8080/orders -d '{"id":"a1","quantity":0}'
```

Things to know:

- In `mark` mode every later runner must be guarded, or invalid data reaches it.
- Dropping with `filterExpr` and replying with a 4xx status cannot be combined: a dropped event sends no reply.
- The 422 reply body is the unchanged request payload.
- Without `onFailure`, a failed event is NAKed: a broker can redeliver it repeatedly and HTTP answers 500.
- `schema.error` never carries payload data: it is a schema location and keyword, or a fixed text such as `invalid JSON`.
