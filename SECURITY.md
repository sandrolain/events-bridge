# Security policy

## Supported versions

Security fixes go into the newest release. Older versions receive no separate fixes, so upgrade to the newest version to get them. See [Compatibility](docs/compatibility.md#supported-versions).

## Report a vulnerability

Do not open a public issue or pull request for a vulnerability.

Report it with [GitHub private vulnerability reporting](https://github.com/sandrolain/events-bridge/security/advisories/new). Only the maintainers can read the report. Include:

- the version, from `events-bridge --version`;
- the connectors involved and a minimal configuration, without real credentials;
- the steps to reproduce the problem, and what an attacker gains.

The discussion, the fix and the public advisory are handled in the same report. There is no guaranteed response time.

## Scope

In scope: the bridge, the function manager, the connectors in this repository, the packages below `sdk/`, the dashboard and the container image.

Examples of problems to report:

- an unauthenticated request that passes the authentication, JWT or signature checks of a source;
- event data that makes a connector read or write outside its configured paths, table or destination;
- credentials written to logs, metadata, metrics or the dashboard, unless the configuration asks for it;
- a request or event that stops the process.

These are documented limits, not vulnerabilities:

- **The configuration is trusted.** Its author can run commands, containers and scripts, and can read files and environment variables.
- **The dashboard has no authentication.** Keep it on a private address. It refuses a `Host` that is neither local nor in `dashboard.allowedHosts`, which protects it from other web pages, not from people who can reach the port.
- **`es5` scripts, functions, plugins and commands are trusted code.** The `es5` runner is not a complete sandbox, and the restrictions on function containers do not contain hostile code. See [`es5`](docs/connectors/es5.md) and [`function`](docs/connectors/function.md#security-limits).
- **Access to the Docker socket gives control of the host.** Anyone who can push to the repository of a function can run code with its container.

For a vulnerability in a dependency or in a program of the image, first check whether the newest release already contains the fix.
