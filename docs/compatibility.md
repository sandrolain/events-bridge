# Compatibility

What stays compatible within version 1.x, and what can change.

Versions follow [Semantic Versioning](https://semver.org). A configuration, function or external gRPC plugin that uses only the stable surfaces keeps working after an upgrade to a later 1.x version.

## Stable in 1.x

| Surface | Defined in |
|---|---|
| Configuration keys, their defaults and their meaning | [Configuration](configuration.md), [connector pages](connectors/README.md) |
| Command-line options, `EB_` environment variables and exit codes | [Configuration](configuration.md#reference) |
| Metadata keys | [Metadata keys](metadata.md) |
| HTTP contract of functions | [Function contract](connectors/function.md#function-contract) |
| EVBF, the binary message format of `cli` and `wasm` | [`cli`](connectors/cli.md), [`wasm`](connectors/wasm.md) |
| Go packages below `sdk/` | [External plugins](connectors/plugin.md#stability) |
| Protocol of external gRPC plugins | [External plugins](connectors/plugin.md#stability) |
| Broker database | [Broker database versions](operations.md#broker-database-versions-and-upgrades) |

A later 1.x version opens a broker database written by an earlier one. The opposite is not supported.

## Not stable

These can change in any version. The changelog lists the changes.

- The `acp` connector: options, metadata keys and behaviour.
- The `gpt` connector: options, metadata keys and behaviour. The remote API changes quickly.
- The HTTP API of the dashboard, and its database.
- Names and attributes of metrics and trace spans.
- Go connector plugins (`.so` files). Build them from the same source version, Go version and dependencies as the bridge.
- Go packages outside `sdk/`.
- The text of log messages and errors.
- The base image, and the versions of the programs inside the container image.
- Anything described as experimental, and behaviour that the documentation does not describe.

## What a minor version can do

A minor version can add configuration keys, metadata keys, connectors, and fields or calls to the plugin protocol. Ignore metadata keys and protocol fields you do not know.

It can also reject a configuration that never worked, or change unsafe behaviour to fix a vulnerability. The changelog marks such a change.

## Deprecation

A stable option or key is first marked as deprecated in its documentation and in the changelog. It keeps working for the rest of 1.x and can be removed in 2.0.

## Supported versions

Fixes, including security fixes, go into the newest release. Older versions receive no separate fixes, so upgrade to the newest 1.x version to get them.

Versions before 1.0.0 are not supported. See [Upgrade to v1](upgrade-to-v1.md).
