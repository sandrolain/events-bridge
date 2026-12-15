# Redis lookup from an ES5 runner

This example gives the ES5 runner read access to a named Redis service through
`services.customerCache.get(key)`. Redis is shared by Compose and listens only
inside the Compose network.

Start the services with `docker compose -f examples/redis-services/compose.yaml up --build`.
Send an event with a `customer.id` metadata value to the HTTP source. Seed a test
record with `docker compose -f examples/redis-services/compose.yaml exec redis
redis-cli SET customer:42 '{"name":"Ada"}'`, then send the key
`customer:42`. A missing Redis key is recorded as `customer.lookup=missing`.

The ES5 example expects `customer.id` to contain the complete Redis key.
