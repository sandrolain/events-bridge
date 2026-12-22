# On-failure destination

This configuration runs a scheduler source every five seconds through a jsonata
runner. The payload is not JSON, so the runner fails with a permanent error,
which is not retried. The bridge then sends a failure record to the `onFailure`
HTTP destination and ACKs the source once the destination accepts it.

Build the project first with `task build`. Start a local receiver in another
terminal. This Python server prints each POST body and returns HTTP 204:

```sh
python3 -c 'from http.server import BaseHTTPRequestHandler, HTTPServer; H=type("H", (BaseHTTPRequestHandler,), {"do_POST": lambda s: (print(s.rfile.read(int(s.headers.get("Content-Length", 0))).decode(), flush=True), s.send_response(204), s.end_headers())}); HTTPServer(("127.0.0.1", 9090), H).serve_forever()'
```

Then run the bridge:

```sh
EB_CONFIG_FILE_PATH=examples/on-failure/config.yaml ./bin/events-bridge
```

Each failure record carries the original payload, the source metadata, and the
`eb.error.*` fields (`runnerIndex`, `runnerType`, `class`, `message`, `time`).
Here `class` is `permanent`. Check the configuration without starting the bridge
with `EB_CONFIG_FILE_PATH=examples/on-failure/config.yaml ./bin/events-bridge --validate`.
