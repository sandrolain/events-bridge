# SQLite services with an ES5 runner

This example stores orders in a SQLite database on a named volume. The runner
grants `query`, `exec`, `get`, and `set` independently. Its request counter uses
a one-hour TTL.

Start the bridge:

```sh
docker compose -f examples/sqlite-services/compose.yaml up --build
```

Create an order by sending the item in the `order.item` request header:

```sh
curl -X POST http://127.0.0.1:18082/ \
  -H 'Content-Type: application/json' \
  -H 'order.item: notebook' \
  -d '{}'
```

The response body is the current order list, for example:

```json
[{"id":1,"item":"notebook"}]
```

Send another request to add an order; the response includes both rows. Stop
the bridge with `docker compose -f examples/sqlite-services/compose.yaml down`.
