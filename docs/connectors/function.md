# function connector

The `function` runner sends each event to a function that you deploy with `git push`.

- A function is a directory with a `Dockerfile` and an HTTP server that listens on a Unix socket.
- Events Bridge builds the image, starts the container and replaces it when the source changes.
- It can be written in any language. The image needs no SDK and no library from Events Bridge.

The pipeline data is the request body. The response body becomes the new pipeline data.

A complete example with three languages and Docker Compose is in [examples/http-function](../../examples/http-function/README.md).

Read [Security limits](#security-limits) before you use it: whoever can push to the function repository runs code on your Docker host.

## Requirements

- Docker Engine 26 or later on the same host as Events Bridge. Its socket is `/var/run/docker.sock` in the commands below.
- The Events Bridge service image, or the Docker CLI with `buildx` next to the bridge.
- A Git repository for each function, or a directory that the process managing the function can read.

## First function

This walk-through runs everything on one machine. It needs `git`, `curl`, ports 3000 and 8080 free on localhost, and a checkout of the Events Bridge repository.

### 1. Get the images

Pull the published Events Bridge image, which has every connector:

```sh
IMAGE=ghcr.io/sandrolain/events-bridge:1
docker pull "$IMAGE"
```

Or build it from the checkout with the connectors of this walk-through. The first build takes several minutes. Set `IMAGE` to the local tag:

```sh
IMAGE=events-bridge:latest
docker/build.sh --platform "linux/$(docker version --format '{{.Server.Arch}}')" \
  --connectors function,git,http --tag "$IMAGE"
```

Build the second image in both cases. It is a small anonymous Git server for local use:

```sh
docker build -t events-bridge-git-http examples/git-http
```

If you have a Git server, use it instead: skip the server in step 2 and set your repository URL in step 3 (see [Git source](#git-source)).

### 2. Start a Git server with an empty repository

```sh
docker network create eb-demo
docker run -d --name git-server --network eb-demo -p 127.0.0.1:3000:8080 \
  -v git-repositories:/var/lib/git/repos events-bridge-git-http
docker exec git-server sh -c 'cd /var/lib/git/repos &&
  git init --bare --initial-branch=main hello.git &&
  git -C hello.git config http.receivepack true &&
  chown -R www-data:www-data hello.git'
```

Anyone who can reach this server can push to it. Keep it on localhost.

### 3. Write the function and the configuration

Make a new directory outside the checkout, with a `hello` directory in it:

```sh
mkdir -p eb-hello/hello
cd eb-hello
```

`hello/server.mjs`:

```js
import { createServer } from 'node:http';

const version = 'v1';

const server = createServer((request, response) => {
  const chunks = [];
  request.on('data', (chunk) => chunks.push(chunk));
  request.on('end', () => {
    // The response body becomes the new event data.
    response.end(`Hello from ${version}. You sent: ${Buffer.concat(chunks)}\n`);
  });
});

server.listen(process.env.SOCKET);

// The process is PID 1, which ignores SIGTERM unless it handles it.
process.once('SIGTERM', () => server.close());
```

`hello/Dockerfile`:

```dockerfile
FROM node:26.15.1-alpine3.25
WORKDIR /app
COPY server.mjs ./
CMD ["node", "server.mjs"]
```

`config.yaml`:

```yaml
source:
  type: http
  reply: true # the caller receives the answer of the function
  options:
    address: ":8080"
    timeout: 40s # the default, 5s, is shorter than the call limit of a function
    routes:
      - { method: POST, path: /hello }

runners:
  - type: function
    options:
      name: hello
      pollInterval: 5s # the default is 1m
      source:
        type: git
        options:
          remoteUrl: "http://git-server:8080/git/hello.git"
          branch: main
```

This endpoint has no authentication. Before you expose it, set up `auth` in the [HTTP source](http.md#source-options).

### 4. Push the function

```sh
cd hello
git init --initial-branch=main
git add .
git commit -m "Version 1"
git remote add origin http://127.0.0.1:3000/git/hello.git
git push origin main
cd ..
```

### 5. Run Events Bridge

```sh
gid=$(docker run --rm -v /var/run/docker.sock:/var/run/docker.sock \
  "$IMAGE" stat -c %g /var/run/docker.sock)

docker run -d --name events-bridge --network eb-demo --stop-timeout 60 \
  --group-add "$gid" \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v events-bridge-functions:/run/events-bridge/functions \
  --mount "type=bind,src=$PWD/config.yaml,dst=/app/config/config.yaml,readonly" \
  -p 127.0.0.1:8080:8080 \
  "$IMAGE"

docker logs -f events-bridge
```

Wait for the line with `function version active`, then press Ctrl+C. The first time, Docker also pulls the Node.js image. Until a version is active, a call waits up to `timeout` (30 seconds) and then answers with status 500.

The group ID gives the container, which does not run as root, access to the engine socket. The volume name must be the value of the `socketVolume` option.

### 6. Call it

```sh
curl --fail-with-body -d 'some data' http://127.0.0.1:8080/hello
```

```text
Hello from v1. You sent: some data
```

### 7. Change it

In `hello/server.mjs`, change `v1` to `v2`. Then commit and push:

```sh
cd hello
git commit -am "Version 2"
git push origin main
cd ..
```

The repository is checked every five seconds. After the build, `docker logs events-bridge` shows a new `function version active` line, and the same call answers `Hello from v2. You sent: some data`. The old version runs until the call timeout has passed, so calls in progress can end.

### 8. Stop and remove

```sh
docker stop events-bridge git-server
docker rm events-bridge git-server
docker volume rm events-bridge-functions git-repositories
docker network rm eb-demo
docker image ls -q --filter label=events-bridge.function.owner=events-bridge | sort -u | xargs docker image rm
```

Use `docker stop`, not `docker rm -f`: a killed bridge leaves the function containers running. The last command removes the function images of every instance that uses the default owner on this engine.

### Without a Git server

A `filesystem` source builds a directory instead of a repository. Add `filesystem` to `--connectors` when you build the image (`--connectors function,filesystem,http`). The published image includes it. Then mount the directory into the container, with `-v "$PWD/hello:/functions/hello:ro"`, and use this `source`:

```yaml
runners:
  - type: function
    options:
      name: hello
      source:
        type: filesystem
        options:
          path: /functions/hello
```

The directory is read again only when Events Bridge (or the function manager) restarts.

A `git` source with a `file://` URL does not work in the service image, which has no `git` program. Use HTTP(S) or SSH.

## Function contract

### Start and stop

| Topic | Contract |
|---|---|
| Socket | Listen for HTTP/1.1 on the Unix socket named in the `SOCKET` environment variable. Do not open a TCP port. |
| Readiness | The function is ready when the socket accepts a connection. This must happen within `readyTimeout`, which includes the creation of the container. |
| Signals | The process is usually PID 1. Handle `SIGTERM`: finish the running requests and exit. When Events Bridge stops a version, Docker kills the container 2 seconds after the signal. |
| User | The function runs with the user of the process that manages it (UID 1000 in the service image), or as UID 1000 when that process is root. The `USER` of the image is not used. |
| Files | The files of the build context are readable by every user (modes `0644` and `0755`). |
| Filesystem | The root filesystem is read-only, and there is no `/tmp`. The function can write to the socket directory, `/run/function`, and to what Docker mounts by itself, such as `/dev/shm`. Files in the socket directory are deleted with the version. |
| Privileges | All Linux capabilities are dropped and privileges cannot be gained. |

### Request

Each event is one request, always `POST /`, whatever the method of the original request. The host is `function`, and each request uses a new connection.

| Part | Content |
|---|---|
| Body | The pipeline data. An empty body can be sent with chunked encoding. There is no `Content-Type` header: the content type of an HTTP event is in the metadata. |
| Query string | The query parameters of an HTTP event (`POST /?a=b`), encoded again and sorted by name. Route on the path `/`, not on the whole request target. |
| `Eb-Event-Id` | The message ID of the source. See [Duplicate events](#duplicate-events): the header is missing when the event has no ID. |
| `Eb-Metadata` | The metadata as one JSON object with string values, in ASCII. The header is missing when no metadata is selected. |
| `traceparent`, `tracestate` | The W3C trace context, when Events Bridge has one for the event (see [OpenTelemetry traces](../architecture.md#optional-opentelemetry-traces)). |

`Eb-Event-Id` is the ID itself when it is printable ASCII without spaces, of at most 256 bytes. Otherwise it is the ID in hexadecimal, or the SHA-256 of an ID longer than 128 bytes.

`Eb-Metadata` details:

- Characters outside ASCII are escaped as `\uXXXX`. A JSON parser decodes them.
- For an HTTP event it contains, among others, `method`, `path` and the request headers in lowercase.
- Credentials are never sent: `Authorization`, `Proxy-Authorization`, `Cookie`, `Set-Cookie`, `X-API-Key`, and the API key, JWT token and signature header names configured on the source. Names match without regard to case. Trace headers are sent as headers, not as metadata.
- The `forwardMetadata` option selects the keys to send.
- The limit is 8192 bytes after escaping. A larger value is a permanent error, and the function is not called. Many HTTP headers can reach it: select the keys that the function needs.

The query string is not filtered. Do not put credentials in it.

### Response

| Response | Result |
|---|---|
| 2xx | The body becomes the pipeline data, also when it is empty. |
| 408, 429, 5xx | Temporary error. |
| Any other status, redirects included | Permanent error. Redirects are not followed. |
| Any status from 200 to 599 with `Eb-Reply: true` | An explicit reply to the original caller, with this status, headers and body. It is not an error. |
| A body larger than `maxResponseBytes` | Permanent error. |

A successful or explicit response can carry an `Eb-Metadata` header: a JSON object whose values are strings. Its keys are added to the event metadata and replace keys with the same name. A value that is not such an object is a permanent error. The headers of a response are limited to 64 KiB in total.

With an [HTTP source](http.md#behavior) and `reply: true`, the caller receives the final pipeline data with status 200, 204 when it is empty, or the status in the `reply.status` metadata key. It receives 500 when the function fails.

An explicit reply (`Eb-Reply: true`):

- reaches the caller only when the source supports HTTP responses and has `reply: true`;
- does not change the pipeline data, and the following runners still run;
- passes on the response headers, except the `Eb-` headers, `Date`, `Content-Length` and the headers of the connection.

## Options

| Option | Type | Default | Required | Meaning |
|---|---|---|---|---|
| `name` | string | none | yes | Function name: lowercase letters, digits and interior hyphens. Up to 63 characters, or 58 with the default `socketDir`. |
| `source` | object | none | yes | `type` and `options` of a build source: [git](#git-source) or [filesystem](#filesystem-source). |
| `dockerfile` | string | `Dockerfile` | no | Path of the Dockerfile inside the source. The build context is always the source root. |
| `pollInterval` | duration | `1m` | no | How often the source is checked for a new revision. |
| `buildTimeout` | duration | `10m` | no | Limit of an image build, and of each access to the source. |
| `readyTimeout` | duration | `30s` | no | Time to start a container and accept a connection. |
| `timeout` | duration | `30s` | no | Limit of one call, including the wait for the socket. Also how long an old version runs after it is replaced. |
| `maxResponseBytes` | int | `10485760` | no | Limit of one response body. |
| `env` | map of strings | empty | no | Environment of the function. Values accept `env:NAME` and `file:/absolute/path` [secret references](../configuration.md#secrets). |
| `forwardMetadata` | list of strings | every key except credentials | no | Metadata keys sent to the function, matched without regard to case. An empty list sends none. |
| `network` | string | `none` | no | Docker network of the function. |
| `memory` | string | `256m` | no | Memory limit of the container. |
| `cpus` | string | `"1"` | no | CPU limit of the container. |
| `pidsLimit` | int | `128` | no | Limit of processes in the container. |
| `owner` | string | `events-bridge` | no | Label of the containers and images, with the same characters as `name`. |
| `socketVolume` | string | `events-bridge-functions` | no | Named volume that the engine mounts in the function containers. |
| `socketDir` | string | `/run/events-bridge/functions` | no | Where that volume is mounted in the bridge and in the manager. |

Durations and numbers must be positive. The socket path, `<socketDir>/<name>/<8 characters>/f.sock`, is limited to 103 bytes.

Rules for `env`:

- Names match `[A-Za-z_][A-Za-z0-9_]*`. `SOCKET`, `HOME`, `PATH`, `GODEBUG` and names that start with `DOCKER_`, `BUILDX_`, `BUILDKIT_` or `LD_` are refused.
- An `env:` reference to a variable that is not set stops the start of the process that manages the function. The same applies to `env:` references in `source.options`. A variable that is set and empty is valid. `--validate` does not check this.
- Secrets are read when the process starts. Restart it after you change one.

`network` values: `none` gives the function a loopback interface only; `bridge` is the default Docker network; another name is a network that already exists on the engine. `host` and `container:...` are refused. The option applies to the running function, not to the image build.

The runner processes one event at a time unless you set `routines` next to `type` (see [runner keys](../configuration.md#runner-keys)). Set it to call a function in parallel.

Each `function` runner is one function with its own name. Two runners, in one or several pipelines, cannot share a name below the same `socketDir`, and startup fails.

### Git source

`source.type: git`. The options are those of the [git build source](git.md#build-source), for example:

```yaml
runners:
  - type: function
    options:
      name: hello
      source:
        type: git
        options:
          remoteUrl: "https://git.example.com/team/hello.git"
          branch: main
          subdir: functions/hello # optional: only this directory
          username: deploy
          password: "env:GIT_PASSWORD"
```

For SSH use an `ssh://user@host/path` URL with `sshKeyFile` and `sshKnownHostsFile`, both mounted in the container that manages the function. The `host:path` short form is not accepted.

- The branch is fetched every `pollInterval`. A new commit is built and deployed.
- `maxFiles` (20000) and `maxBytes` (256 MiB) limit the files of a revision.
- Symbolic links and submodules are refused.
- Leave `repositoryPath` out. The clone is then kept in the socket volume, in a directory that depends on `remoteUrl`, so you can change the URL.
- If you set `repositoryPath`, it is used as it is. It must be an absolute path that the manager can write, different for each function. After a change of `remoteUrl`, deployments fail until you empty the directory or set another path.

### Filesystem source

`source.type: filesystem`, with `path`, `maxFiles` (10000) and `maxBytes` (256 MiB). See [filesystem build source](filesystem.md#build-source).

- The directory is read once after each start of the managing process, not every `pollInterval`. An unchanged directory is not built again.
- A directory that did not build or start is read again at each [retry](#rejected-revisions).
- Symbolic links are refused.

## Updates, failures and retries

### New revisions

A revision is built while the active version answers. The new version is started next to it. When its socket accepts a connection, new calls go to it. The old version is removed `timeout` plus one second later. A call that already reached the old version can therefore finish.

The image is named after the revision and the Dockerfile. An image that exists is not built again, so moving the branch back to the previous commit deploys without a build. A revert commit is a new revision and is built.

### Rejected revisions

A revision that does not build, or does not accept a connection within `readyTimeout`, is rejected. The active version does not change. The log has the line `function revision rejected; the active version does not change` with the last output of the build or the container.

The same revision is tried again after 1, 5 and 15 minutes, and then not until the revision changes or the managing process restarts. A new commit is deployed at the next poll.

When the Docker engine does not answer or the source cannot be read, nothing is rejected: the deployment is tried again at the next poll, with the log line `function deployment failed; retrying at the next poll`. This includes a wrong address or branch, a symbolic link and a source above its limits.

### Crashes and restarts

| Event | What happens |
|---|---|
| The function container stops or is removed, or it refuses connections for `readyTimeout` | The same image is started again: at once, then after 1, 2, 4 seconds and so on, up to 1 minute. The delay starts again after a version has run for 1 minute. |
| The function hangs but its socket still accepts connections | **It is not restarted.** Calls fail after `timeout`. Stop its container, or push a new revision. |
| The Docker engine does not answer | Running functions still receive calls. Nothing is deployed or restarted until it answers. |
| Restart of the bridge (built-in form) | The function containers are stopped with the bridge and started again from the existing image. No build and no access to the repository is needed. |
| Restart of the function manager (separate form) | The functions keep running. The manager adopts them. |
| The managing process is killed, or the host restarts | At the next start, running functions are adopted and stopped ones are started again. Function containers have no Docker restart policy, so give the managing container one. |

A configuration change is applied at the next start: the same image is started with the new options. A change of `dockerfile` builds again.

### Stopping

In the built-in form the bridge stops its functions when it stops, all at the same time. This can take up to 20 seconds, and a pipeline has 30 seconds to close. Docker waits 10 seconds by default before it kills a container, so set `--stop-timeout 60`, or `stop_grace_period: 60s` in Compose. Containers that are left behind are adopted or removed at the next start.

## Errors and duplicate events

### Temporary and permanent errors

| Error | Class |
|---|---|
| No function yet, connection refused, or no response within `timeout` | temporary |
| Connection closed before a complete response | temporary |
| Status 408, 429 or 5xx | temporary |
| Any other status that is not 2xx, without `Eb-Reply` | permanent |
| Response body above `maxResponseBytes`, invalid `Eb-Metadata`, invalid reply status | permanent |
| Event metadata above 8192 bytes | permanent |

The function runner is like every other runner for the bridge:

- `retry` on the runner calls it again after a temporary error. A permanent error is not retried.
- After the last attempt the event goes to the [`onFailure` destinations](../configuration.md#on-failure-destinations), if any. Otherwise the source message is rejected (NAK).
- `onError: continue` logs the error and runs the next runner.

See [runner keys](../configuration.md#runner-keys).

A missing function does not stop the bridge at startup. Its calls fail with a temporary error until it exists.

### Duplicate events

The runner never repeats a request that it has sent. A function can still receive one event more than once:

- you set `retry` on the runner, and a call failed or timed out after the function did its work;
- the source delivers the event again after a NAK, a crash or a failed acknowledgement;
- an HTTP caller sends the request again.

A function with external effects must be idempotent. `Eb-Event-Id` is useful as an idempotency key only when the source gives each event a unique ID that stays the same on redelivery:

- The HTTP source takes it from the `X-Request-ID` request header. Without that header there is no `Eb-Event-Id`.
- Kafka uses the message key, which need not be unique. MQTT uses the 16-bit packet ID, which is reused.

Otherwise use a business identifier in the event data or metadata. The bridge can also skip events that it has already processed: see [event deduplication](../architecture.md#event-deduplication).

## Built-in and separate manager

The manager builds, starts and replaces the functions. It runs inside the bridge (built-in form) or in a second container from the same image and configuration (separate form).

| | Built-in | Separate |
|---|---|---|
| Containers | one | bridge and `function-manager` |
| Engine socket | bridge | manager only |
| Secrets of `env` and `source` | bridge | manager only |
| `EB_FUNCTION_MANAGER` in the bridge | unset | `external` |
| Socket volume in the bridge | read-write | read-only |
| Bridge restart | stops and restarts the functions | functions keep running |

What the containers need in the separate form:

| Need | Bridge | Manager |
|---|---|---|
| Command | none (default) | `function-manager` |
| Configuration | the same file | the same file |
| Socket volume at `socketDir` | read-only | read-write |
| Engine socket and its group | no | yes |
| Access to the Git server or function directory | no | yes |
| Variables of the pipeline source and other runners | yes | no |
| Variables of function `env` and `source` | no | yes |

- `EB_FUNCTION_MANAGER` accepts only `external`. Unset or empty selects the built-in form. Another value is an error.
- Run both containers as the same user, as the service image does by default. The socket directories are private to the user of the manager.
- Give both containers the same `EB_*` overrides of the function options.
- One manager per function: a second one, for example a built-in bridge that still runs, stops with `function "..." is already managed below ...`.
- The bridge can read the whole socket volume, which holds the copies of the function repositories.

The `docker run` commands of both containers are in [Run the function manager separately](../../docker/README.md#run-the-function-manager-separately). Compose files for both forms are in [examples/http-function](../../examples/http-function/README.md#separate-function-manager).

**Use the separate form when the Events Bridge instance has sensitive credentials or access to internal networks.** The bridge, which receives the events, then has no control over the Docker engine. A [docker](docker.md) or [acp](acp.md) runner in the same bridge gives it engine access again and cancels this benefit.

Outside the service image the command is `events-bridge function-manager`, and the command must be the first argument.

## Logs and troubleshooting

The messages of the manager have `context="Function Manager"` and the function name. They are in the logs of the bridge, or of the `function-manager` container. See [operating the functions](../operations.md#operating-functions).

The output of a function is in its container logs, limited to 30 MB:

```sh
docker ps --filter label=events-bridge.function.name=hello
docker logs <container>
```

## Clean-up

Removed automatically:

- an old version, `timeout` after it was replaced;
- function images other than the one of the active version and the previous one;
- leftovers of an interrupted manager;
- the containers, images and directories of functions that are no longer in the configuration. One minute after start, a manager removes those of its `owner` and `socketVolume` that no manager holds. This needs at least one configured function.

Kept: the active and previous images, the socket volume with the repository clones and the saved state, the base images and the build cache. Events Bridge never prunes the build cache, which all projects on the engine share.

In the separate form, function containers also keep running after the bridge and the manager are removed.

To remove everything, stop the bridge and the manager, then run these commands with your `owner` and `socketVolume`:

```sh
docker ps -aq --filter label=events-bridge.function.owner=events-bridge \
  --filter label=events-bridge.function.volume=events-bridge-functions | xargs docker rm -f
docker image ls -q --filter label=events-bridge.function.owner=events-bridge | sort -u | xargs docker image rm
docker volume rm events-bridge-functions
```

**Give each instance on one Docker engine its own `owner` and `socketVolume`.** Two instances that share both can remove the functions of each other, and the image command above matches every instance with that owner.

## Security limits

- Access to the Docker engine is close to root access on the host. The managing process has it.
- Whoever can push to a function repository runs code on your Docker engine, during the build too. Builds have network access, on the default build network, whatever the `network` option says. The Dockerfile chooses the base images. Protect the repository and the branch like production access.
- The container restrictions limit the damage of a compromised dependency. They are not a sandbox for hostile code. Run only code that your team controls.
- By default a function has no network. A `network` gives it the access of that Docker network.
- The socket directory of a function has no size limit of its own.
- Write function secrets as `env:` or `file:` references, not as values in the configuration. Anyone with access to the engine can still read them with `docker inspect`.
- A function does not receive the credential metadata of the event, but it receives the other headers, the query string and the data.

## Known limits

- No Kubernetes. The bridge, the manager and the functions share one host.
- One container per function: no replicas, no scaling, no stop of idle functions.
- No build secrets and no private base images.
- No push webhook: the source is polled.
