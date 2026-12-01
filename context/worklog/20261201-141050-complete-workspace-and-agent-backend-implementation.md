---
kind: worklog
uid: 01a231ba-bb1a-7283-ae2e-0a44fb2da94c
summary: Implemented an attempt-scoped workspace and both ADK and containerized ACP runners with virtual event-scoped MCP file access. Focused tests, lint, and build pass; live Copilot ACP/MCP remains unverified without a usable credential and model call.
context: Continue the accepted workspace and agent backend implementation, replacing the unconfined OpenCode proof with the official Copilot CLI container.
agent: Codex
created: 2026-12-01T13:10:50Z
updated: 2026-12-01T13:12:07Z
project: events-bridge
links:
  - plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md

sources:
  - plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md
---
## 2026-12-01 14:11 — Workspace and agent backend implementation

- **Actor**: Codex
- **Plan ref**: `plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md`

**Summary**

Implemented attempt-scoped Git workspaces, shared policy-checked file access, and ADK plus containerized Copilot ACP runners. ACP agents access artifacts through opaque event-scoped MCP URIs; the container receives no host workspace or Docker socket mount.

**Changes made**

- `src/workspace/`: rooted local workspace, event URI namespace, file policy/audit, Git snapshot and bounded patch collection.
- `src/bridge/`, `src/message/`, `src/config/`, `src/connectors/git/`: workspace acquisition/propagation/cleanup and snapshot metadata.
- `src/connectors/acp/`: Copilot CLI ACP lifecycle in a hardened Docker-compatible container, MCP file tools, Docker context resolution and bounded output.
- `src/connectors/adk/`: ADK Go backend with explicit workspace read/write tools and secret-reference support.
- `README.md`, `go.mod`, `go.sum`: configuration documentation and pinned dependencies.

**Decisions made**

- Use the installed Docker CLI and selected Docker context; when no context is configured, resolve the active context. Fail closed if context/daemon resolution fails.
- Pin the official multiarch Copilot CLI image by OCI index digest. Keep ACP filesystem and terminal callbacks disabled; expose only event-scoped MCP artifact tools.
- Keep network egress unrestricted for the feasibility pilot.

**Deviations from plan/task**

- Replaced the initially tested OpenCode process with the official Copilot CLI container after the OpenCode probe showed internal file reads bypassed bridge callbacks.

**Blockers encountered**

- Live Copilot ACP session/model turn and container-to-host MCP connectivity remain unverified; this requires a usable GitHub Copilot credential and a model call. No model request was made in this implementation pass.

**Validation**

- **passed** — affected packages: `go test -count=1 ./src/connectors/acp ./src/connectors/adk ./src/connectors/git ./src/workspace ./src/bridge ./src/config ./src/message`.
- **passed** — `task lint` and `task build`.
- The earlier full project gate remains non-green for the unrelated failures already recorded in the plan.

**Next steps**

- Run one authorized live ACP/MCP turn with a configured Copilot token, then close the remaining validation item if the container-to-host MCP route and patch flow pass.

**Signal review**

- `none`; the remaining live qualification is already recorded in the plan.
