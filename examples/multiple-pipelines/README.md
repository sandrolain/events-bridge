# Multiple supervised pipelines

One process runs three pipelines and shows them in one dashboard:

| Pipeline | Source | Processing | Host port |
| --- | --- | --- | --- |
| `orders` | HTTP `POST /orders` | ES5 computes the order total | 18091 |
| `invoices` | HTTP `POST /invoices` | JSON Schema validation, then JSONata | 18092 |
| `heartbeat` | Scheduler, every 10 seconds | Pass-through | none |

`orders` overrides the shared restart policy with a limit of three restarts per
10-minute window.

Start the example from the repository root:

```sh
docker compose -f examples/multiple-pipelines/compose.yaml up --build
```

Send an order:

```sh
curl -X POST http://127.0.0.1:18091/orders \
  -d '{"id":"A-1","items":[{"price":4.5,"quantity":2},{"price":1,"quantity":3}]}'
```

Send a valid invoice, then an invalid one that is answered with `422`:

```sh
curl -i -X POST http://127.0.0.1:18092/invoices -d '{"number":"2026-001","amount":120}'
curl -i -X POST http://127.0.0.1:18092/invoices -d '{"number":""}'
```

Open the dashboard at <http://127.0.0.1:18090>. The runners set `captureLogs: true`, so that the
dashboard records their executions. The state of each pipeline is
also available from the API:

```sh
curl http://127.0.0.1:18090/api/v1/pipelines
```

Stop the example with `docker compose -f examples/multiple-pipelines/compose.yaml down`.
The dashboard database stays inside the container and is removed with it.
