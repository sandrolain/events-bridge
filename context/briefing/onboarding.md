---
kind: briefing
uid: 01a21b78-135d-7deb-ab74-4773045dd606
subject: onboarding
status: active
updated: 2026-11-29T10:43:04Z
summary: Onboarding guide to the repository architecture, contribution rules, and reproducible project commands.
---
## Artifacts

- [README.md](../../README.md) — product overview, configuration, quick start, and pipeline model.
- [AGENTS.md](../../AGENTS.md) — authoritative contributor and project rules.
- [go.mod](../../go.mod) and [.tool-versions](../../.tool-versions) — Go version and dependencies.
- [taskfile.yaml](../../taskfile.yaml) — canonical build, test, lint, and delivery commands.
- [CI workflow](../../.github/workflows/ci.yml) and [security workflow](../../.github/workflows/security.yml) — automated checks.
- Runtime entry points: [main.go](../../src/main.go), [bridge.go](../../src/bridge/bridge.go), [source.go](../../src/connectors/source.go), and [runner.go](../../src/connectors/runner.go).

## Map

- `src/main.go` loads configuration, creates the bridge, runs it, and handles graceful shutdown.
- `src/config/` loads and validates configuration; `src/bridge/` orchestrates event flow; `src/connectors/` defines connector contracts and implementations; `src/message/` holds message types and helpers.
- `src/common/`, `src/utils/`, and `src/testutil/` contain shared helpers, plugin loading, and test support.
- `src/connectors/<name>/` contains protocol and processing plugins. `task build` emits connector `.so` files under `bin/connectors/` and the application binary at `bin/events-bridge`.
- `testers/`, `localtest/`, and `docker/` support examples and local/integration environments. `.github/workflows/` holds CI and security automation.
- Re-derive the current source layout with `sdt ls --dir src --depth 1`; inspect connectors with `sdt ls --dir src/connectors --depth 1`.

## Roles

- **Source connector** — produces `*message.RunnerMessage` values through `Produce(buffer)` and releases resources with `Close()`. Source plugins expose `NewSource`.
- **Runner connector** — transforms, filters, enriches, or publishes each message through `Process(context.Context, *message.RunnerInput)` and closes with `Close()`. This is a breaking signature; external runner plugins must rebuild to implement it. The bridge passes its run context, which runners should propagate to downstream calls and use as the parent for operation timeouts. Some client APIs cannot cancel work once started, so cancellation may stop waiting while the operation continues until its own timeout. Runner plugins expose `NewRunner`.
- **Destination** — configured as the final runner. The README calls this pipeline stage a Target, but the core connector contracts are `Source` and `Runner`; there is no separate `Target` interface in `src/connectors/`.
- **Core flow** — configuration enters through `src/config/`, then `src/bridge/` starts the source and passes messages through configured runners.

## Rules

- Read [AGENTS.md](../../AGENTS.md) before changing code; it owns the full repository workflow and safety rules.
- Keep code, comments, and documentation in English. Follow Go idioms and `gofmt`, handle errors explicitly, and preserve the existing package/plugin boundaries.
- Add or update behavior-focused tests for code changes. The project coverage target is at least 80%; use `task test`'s report and avoid unrelated coverage-only tests. Keep benchmarks in separate `*_bench_test.go` files.
- Run focused tests and `task lint` for Go changes; use `task check` as the full delivery gate when its tools are available. Update relevant documentation, preserve compatibility, and document intentional breaking changes.
- Update dependencies only when needed and verify compatibility. Optimize when measurement identifies a bottleneck; for security-sensitive changes, preserve validation and secret-handling boundaries and run relevant security checks.
- Apply semantic versioning to published releases and public API changes. Do not run Git commands; propose changes only. Use Conventional Commits format for suggested commit messages.
- Put temporary work in `context/tmp/`, not `/tmp` or the repository root. Change context-document status and checklist state only through the SDT CLI.

## Derived facts

Run these commands from the repository root; re-run them rather than trusting copied values.

| Fact | Current value | Derive it with |
|---|---|---|
| Go toolchain | Go 1.27.4, declared in both files | `sdt read -p .tool-versions --numbered`; cross-check with `sdt read -p go.mod --lines 1:4 --numbered` |
| Build outputs | `task build` creates `bin/events-bridge` and connector plugins in `bin/connectors/` | `sdt read -p taskfile.yaml --lines 188:201 --numbered`; cross-check with `sdt read -p README.md --lines 317:332 --numbered` |
| Unit tests and coverage | `task test` builds test assets, runs `go test` over `./src/...` with atomic coverage, and writes coverage reports | `sdt read -p taskfile.yaml --lines 93:107 --numbered` |
| Integration tests | `task test-integration` runs Kafka, Redis, and PostgreSQL integration tests; Docker/Testcontainers are required | `sdt read -p taskfile.yaml --lines 120:129 --numbered`; cross-check with `sdt read -p README.md --lines 478:487 --numbered` |
| Delivery gate | `task check` runs format check, lint, Trivy, tests, license checks, and Hadolint | `sdt read -p taskfile.yaml --lines 152:160 --numbered` |

## Delta

2026-11-27 — First complete onboarding, second-verified against independent repository evidence: the pipeline description was checked against the connector interfaces and bridge loader; Go 1.27.4 was checked in `.tool-versions` and `go.mod`; build and test commands were checked against `taskfile.yaml` and the README. The destination is documented as the final Runner because the core has no separate Target interface. Re-derive the volatile details with the commands in the table above.
