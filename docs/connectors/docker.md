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
| volumes | []object | [] | no | [Named volumes](#named-volumes) to mount into the job. |
| volumes[].name | string | — | yes | Volume name: at least two letters, digits, `_`, `.` or `-`, starting with a letter or digit. A path is refused. |
| volumes[].target | string | — | yes | Absolute, clean path in the container. |
| timeout | duration | 10m | no | Maximum job duration. |
| workingDir | string | /workspace | no | Container working directory; must be a clean path under `/workspace`. |
| captureOutput | bool | false | no | Capture container output for message processing. |

## Behavior

The workspace is mounted at `/workspace`; no message payload is piped to stdin. Stdout and stderr are always collected into bounded `docker.output` metadata. `captureOutput` enables forwarding that output to a log sink when available. At the first runner start in each process, containers carrying the configured owner label are removed. Later runners with the same Docker binary, daemon selection and owner do not repeat this, so restarting a pipeline does not stop its running jobs. The connector is a runner and has no source settlement or reply operations.

When the bridge removes a container, it also removes its anonymous volumes, which Docker creates for each `VOLUME` of the image. Named volumes remain.

## Named volumes

Each job starts in a new container, so files outside `/workspace` are lost when it ends. A named volume keeps them for the next job. Use one for a tool cache:

```yaml
runners:
  - type: docker
    options:
      image: ghcr.io/gohugoio/hugo:v0.171.2
      command: ["--destination", "dist"]
      volumes:
        - name: hugo-cache
          target: /cache
```

- **Target:** it cannot be `/`, and it cannot equal, contain or be inside `/workspace` or `/var/run/docker.sock`. Two entries cannot have the same target. An invalid entry stops startup.
- **Lifecycle:** Docker creates a missing volume at the first job, on the daemon that runs the job. The bridge never deletes a named volume.
- **Size:** Docker does not limit it. To reset a cache, stop the pipeline and run `docker volume rm hugo-cache` on the same daemon.
- **Permissions:** a new volume takes the owner of the target directory in the image. If the image does not have that directory, root owns the volume and a job with another user cannot write to it.
- **Interrupted jobs:** a job that is stopped can leave incomplete files in the volume. Use tools that tolerate this, and reset the volume if later jobs keep failing.

## Security

Jobs that share a volume must trust each other: one job can change files that the next one uses. Give a job that runs untrusted code its own volume, not the one of a job that publishes or deploys.

The `volumes` option does not accept host directories. But anyone with access to the daemon can create a volume that points to one, and the bridge does not detect it. Check with `docker volume inspect` if you did not create the volume.

`allowedImages` restricts image selection when non-empty. `workingDir` is constrained below `/workspace`; the daemon socket is not mounted unless explicitly enabled. Mounting it gives the container access to the selected daemon. The bridge sets no memory, CPU or network limit on job containers; set them in the daemon or the command when needed.

On completion the runner adds `docker.output` and, when an exit status is available, `docker.exit_code` to message metadata; a launch error without an exit status can leave `docker.exit_code` absent. If the output buffer exceeded its cap it also sets `docker.output_truncated` to `true`. Non-zero exits and cleanup failures are returned as errors. A workspace must be attached to the message.
