# MongoDB services with an ES5 runner

This example seeds two customers and grants `query` and `exec` separately.
The runner looks up the name from the `customer.name` request header, adds an
unknown name, or renames a seeded match.

Start the services:

```sh
docker compose -f examples/mongodb-services/compose.yaml up --build
```

Look up and rename Ada:

```sh
curl -X POST http://127.0.0.1:18083/ \
  -H 'Content-Type: application/json' \
  -H 'customer.name: Ada Lovelace' \
  -d '{}'
```

The response includes the matching customer and the write result, for example:

```json
{"customers":[{"_id":"...","name":"Ada Lovelace","city":"London"}],"result":{"matchedCount":1,"modifiedCount":1,"upsertedCount":0}}
```

Send `customer.name: Linus Torvalds` to insert a customer. Stop the services
with `docker compose -f examples/mongodb-services/compose.yaml down`.
