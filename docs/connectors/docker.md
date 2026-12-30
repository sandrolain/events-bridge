# docker connector

The Docker connector runs the configured command in a short-lived container for each message. It provides a runner.

## Example

```yaml
runners:
  - type: docker
    options:
      image: alpine:3.20
      command: ["/bin/sh", "-c", "cat >/dev/null"]
```

## Runner options

| Key | Type | Default | Required | Meaning |
|---|---|---|---|---|
| image | string | — | yes | Container image. |
| command | []string | — | yes | Container command and arguments. |
| dockerBinary | string | docker | no | Docker-compatible executable. |
| dockerContext | string | empty | no | Docker context passed to the CLI. |
| dockerHost | string | empty | no | Daemon endpoint passed as host. |
| owner | string | events-bridge | no | Ownership label used to find and remove this instance's containers. Bridge processes sharing one daemon need different owners. |
| allowedImages | []string | [] | no | Exact names or `path.Match` patterns allowed for `image`. |
| mountDockerSocket | bool | false | no | Mount daemon socket into the job at `/var/run/docker.sock`. |
| daemonSocket | string | /var/run/docker.sock | no | Daemon-host socket path to mount. |
| timeout | duration | 10m | no | Maximum job duration. |
| workingDir | string | /workspace | no | Container working directory; must be a clean path under `/workspace`. |
| captureOutput | bool | false | no | Capture container output for message processing. |

## Behavior

The workspace is mounted at `/workspace`; no message payload is piped to stdin. Stdout and stderr are always collected into bounded `docker.output` metadata. `captureOutput` enables forwarding that output to a log sink when available. At the first runner start in each process, containers carrying the configured owner label are removed. Later runners with the same Docker binary, daemon selection and owner do not repeat this, so restarting a pipeline does not stop its running jobs. The connector is a runner and has no source settlement or reply operations.

## Security

`allowedImages` restricts image selection when non-empty. `workingDir` is constrained below `/workspace`; the daemon socket is not mounted unless explicitly enabled. Mounting it gives the container access to the selected daemon. The bridge sets no memory, CPU or network limit on job containers; set them in the daemon or the command when needed.

On completion the runner adds `docker.output` and, when an exit status is available, `docker.exit_code` to message metadata; a launch error without an exit status can leave `docker.exit_code` absent. If the output buffer exceeded its cap it also sets `docker.output_truncated` to `true`. Non-zero exits and cleanup failures are returned as errors. A workspace must be attached to the message.
