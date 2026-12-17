# PostgreSQL lookup from an ES5 runner

This example grants the ES5 runner the `query` operation on a PostgreSQL
service. The service exposes the configured `customerById` query; the script
passes only its name and an `id` parameter, then writes the returned rows to
the message data and lookup status to metadata.

Start the services with
`docker compose -f examples/pgsql-services/compose.yaml up --build`.
Send a customer id in the `customer.id` metadata header:

```sh
curl -X POST http://127.0.0.1:18081/ \
  -H 'Content-Type: application/json' \
  -H 'customer.id: 42' \
  -d '{}'
```

The seeded id `42` returns Ada Lovelace. Use `7` for Grace Hopper. The
connection credentials are for this local Compose example, and PostgreSQL is
available only on the Compose network. Stop the services with
`docker compose -f examples/pgsql-services/compose.yaml down`.
