# Durable derived events

This example publishes an `orders.created` event to the local persistent broker.
The `order-receiver` and `order-audit` pipelines subscribe independently, so
each gets its own delivery even though both read the same topic. The receiver
pipeline posts the event payload to `/orders`; the audit pipeline independently
posts it to `/audit` on the same receiver service.

The broker file is `/app/data/events.db` on the named `derived-events-data`
volume. The bridge image runs as UID/GID `1000:1000`, and the Dockerfile creates
`/app/data` owned by that user so the mounted volume is writable.

Start the bridge and receiver from the repository root:

```sh
docker compose -f examples/derived-events/compose.yaml up --build
```

Send an order:

```sh
curl -i -X POST http://127.0.0.1:18093/orders \
  -H 'Content-Type: application/json' \
  -d '{"id":"A-1","customer":"Ada","total":42.50}'
```

The receiver prints the request path and the payload of each delivered event:

```sh
docker compose -f examples/derived-events/compose.yaml logs -f receiver
```

To see durable pending delivery survive a bridge restart, stop the receiver,
submit a few orders, restart the bridge, then start the receiver again:

```sh
docker compose -f examples/derived-events/compose.yaml stop receiver
curl -i -X POST http://127.0.0.1:18093/orders \
  -H 'Content-Type: application/json' \
  -d '{"id":"A-2","customer":"Lin","total":18.25}'
curl -i -X POST http://127.0.0.1:18093/orders \
  -H 'Content-Type: application/json' \
  -d '{"id":"A-3","customer":"Sam","total":7.00}'
docker compose -f examples/derived-events/compose.yaml restart events-bridge
docker compose -f examples/derived-events/compose.yaml start receiver
docker compose -f examples/derived-events/compose.yaml logs -f receiver
```

The receiver pipeline retries a failed HTTP delivery after 5 seconds and backs
off to at most 30 seconds. The configured `maxDeliveries: 1000` leaves ample
time for this short demonstration. After an event reaches `maxDeliveries`, the
broker moves it to the dead queue instead of retrying it.

Stop the services and remove the named broker volume when finished:

```sh
docker compose -f examples/derived-events/compose.yaml down --volumes
```
