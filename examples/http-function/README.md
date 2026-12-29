## HTTP functions deployed with `git push`

Three functions, in Go, Node.js and Python, behind an HTTP endpoint. Each function is a
directory with a Dockerfile and a small HTTP server, kept in its own Git repository. Push a
commit and Events Bridge builds it and replaces the running version without losing requests.

The example starts a small anonymous Git server, Events Bridge and Caddy. The request goes
Caddy, then the HTTP source, then the `function` runner of the path, then the function
container. Both published ports are on the loopback address only.

| Path | Function | Repository |
|---|---|---|
| `/go` | `functions/go` | `function-demo/go` |
| `/node` | `functions/node` | `function-demo/node` |
| `/python` | `functions/python` | `function-demo/python` |

### Requirements

- Docker Engine 26 or later with the Compose plugin, its socket at `/var/run/docker.sock`
- `curl` and `git`
- Ports 13000 and 18080 free on localhost
- A checkout of this repository: the images are built from it. If you copy this directory
  elsewhere, write `EVENTS_BRIDGE_DIR=/path/to/events-bridge` to `.env` in the copy.

Anyone who can use the engine socket can control the host, and anyone who can push to a
repository runs code on it. Do not expose this example beyond your machine.

### Start

From this directory:

```sh
./init.sh
docker compose up -d --build
```

`init.sh` starts the Git server, creates the three repositories from `functions/`, and writes
the group of the engine socket to `.env`. The first build of the Events Bridge image takes
several minutes.

### Call

```sh
TOKEN=local-staging-token-change-me
curl --fail-with-body -H "Authorization: Bearer $TOKEN" -d 'some data' 'http://127.0.0.1:18080/go?name=Ada'
curl --fail-with-body -H "Authorization: Bearer $TOKEN" -d 'some data' http://127.0.0.1:18080/node
curl --fail-with-body -H "Authorization: Bearer $TOKEN" -d 'some data' http://127.0.0.1:18080/python
```

```text
Hello Ada from Go v1 (POST /go). Data: some data
Hello world from Node v1 (POST /node). Data: some data
Hello world from Python v1 (POST /python). Data: some data
Signature: <16 hexadecimal digits>
```

A function that is still being built answers with status 500: wait and call again.

Each function receives the event data as the body of `POST /`, the query string of the request,
and the `Eb-Metadata` header, a JSON object with the method and path among other values. Its
answer is the response. The Python function also signs its answer with `FUNCTION_SECRET`,
which only that function receives (the `env` option in `config.yaml`).

### Change a function

```sh
git clone http://127.0.0.1:13000/git/function-demo/go.git my-go-function
cd my-go-function
# In main.go, change "v1" to "v2".
git commit -am "Version 2"
git push origin main
```

The repository is checked every five seconds. Call `/go` again after the build.

You can also edit the files under `functions/` and run `./init.sh` again. It commits them over
the content of the repositories, including changes that you pushed from a clone.
`./init.sh --reset-functions` recreates the three repositories and removes their history.

### A push that fails

A version that does not build, or that does not listen on `SOCKET` within 30 seconds, is
rejected: the previous version keeps answering. The reason is in the logs:

```sh
docker compose logs events-bridge | grep 'revision rejected'
```

The same revision is tried again after 1, 5 and 15 minutes. Push a fix to deploy it at once.

### Separate function manager

With `compose.yaml` the bridge builds and runs the functions itself, so it has the engine
socket. With `compose.separate.yaml` a second container, `function-manager`, does that. The
bridge has no engine socket and no function secret and only calls the functions; the manager
does not receive the bearer token.

```sh
./init.sh
docker compose -f compose.separate.yaml up -d --build
```

Read the build messages with `docker compose -f compose.separate.yaml logs function-manager`.
Restarting the manager does not interrupt the functions.

### Switch between the forms

Stop one form before you start the other:

```sh
docker compose down                             # before the separate form
docker compose -f compose.separate.yaml down    # before the built-in form
```

If both run, the second process that manages the functions stops with the message
`function "go" is already managed below ...`. After the separate form, the built-in bridge
takes over the functions that still run.

### Stop and remove

Built-in form: `docker compose down` stops the bridge and removes the function containers.

Separate form: the functions keep running after `docker compose -f compose.separate.yaml down`.
Remove their containers:

```sh
docker ps -aq --filter label=events-bridge.function.owner=events-bridge \
  --filter label=events-bridge.function.volume=events-bridge-functions | xargs docker rm -f
```

In both forms, the function images and the volumes remain for the next start. To delete them,
with the repositories and your pushed changes:

```sh
docker compose down --volumes
docker image ls -q --filter label=events-bridge.function.owner=events-bridge | sort -u | xargs docker image rm
```

`events-bridge` is the default owner: on a machine where other Events Bridge instances run
functions with the same owner, the image command matches their images too.

### Change names and ports

Set these variables in the environment or in `.env`:

| Variable | Default |
|---|---|
| `COMPOSE_PROJECT_NAME` | the directory name |
| `HTTP_PORT`, `GIT_PORT` | `18080`, `13000` |
| `FUNCTIONS_VOLUME` | `events-bridge-functions` |
| `FUNCTION_OWNER` | `events-bridge` |
| `BRIDGE_TOKEN`, `FUNCTION_SECRET` | local example values |
| `EVENTS_BRIDGE_IMAGE`, `GIT_HTTP_IMAGE` | `events-bridge:http-function`, `events-bridge-git-http:local` |
| `EVENTS_BRIDGE_DIR` | `../..` |

Replace the token and the secret before you use anything like this elsewhere.

### If you used the previous example

The previous version of this example ran one Go function inside the bridge container, at
`/function`, with a dashboard. Its services have the same names, so
`docker compose up -d --build` replaces them. Its two volumes are no longer used:

```sh
docker volume rm http-function_function-releases http-function_dashboard-data
```

The old `function-demo/hello` repository stays in the `git-repositories` volume, unused.
