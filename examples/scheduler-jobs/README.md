# Scheduler jobs

These configurations pair the scheduler source with one runner each. Their
six-field schedules fire every five seconds. Build the project first with
`task build`, then run one configuration at a time:

```sh
EB_CONFIG_FILE_PATH=examples/scheduler-jobs/cli.yaml ./bin/events-bridge
```

For `http.yaml`, start a local receiver in another terminal. This small Python
server prints each POST body and returns HTTP 204:

```sh
python3 -c 'from http.server import BaseHTTPRequestHandler, HTTPServer; H=type("H", (BaseHTTPRequestHandler,), {"do_POST": lambda s: (print(s.rfile.read(int(s.headers.get("Content-Length", 0))).decode(), flush=True), s.send_response(204), s.end_headers())}); HTTPServer(("127.0.0.1", 9090), H).serve_forever()'
```

Then run `http.yaml`. `cli.yaml` uses the SDK-backed example program, which
reads the event from stdin and writes its encoded response to fd 3. `docker.yaml`
runs `echo` in the public `alpine` image; Docker must be installed and its daemon
available to the bridge. The Docker runner bind-mounts the event workspace from
the system temporary directory. If the daemon cannot see that directory (for
example Colima on macOS), the job fails with exit status 125: start the bridge
with `TMPDIR` set to a shared directory, such as one under your home.
