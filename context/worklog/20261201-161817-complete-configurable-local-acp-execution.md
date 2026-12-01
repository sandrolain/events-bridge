---
kind: worklog
uid: 01a2322f-6912-7a51-8fa2-0874cc621367
summary: Added configurable local-process ACP execution with event-scoped MCP tools, documented its host-permission boundary, and verified it with deterministic, Docker and live Copilot tests.
context: Complete the ACP execution backend options requested for attempt-scoped event workspaces.
agent: Codex
created: 2026-12-01T15:18:17Z
updated: 2026-12-01T15:30:18Z
project: events-bridge
links:
  - plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md

sources:
  - plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md
---
## 2026-12-01 16:19 — Configurable local ACP execution

- **Actor**: Codex
- **Plan ref**: `plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md`

**Summary**

Added a selectable local ACP process mode alongside the default hardened Docker mode. Local agents use a temporary working directory and loopback MCP endpoint; event artifact tools continue to expose only virtual URIs. The README documents local process permissions and Docker versus host authentication.

**Changes made**

- `src/connectors/acp/acprunner.go`, `mcp.go`: local/Docker execution selection, environment, temporary working directory, loopback MCP, and model ID/name matching.
- `src/connectors/acp/acprunner_test.go`, `acprunner_integration_test.go`: execution defaults, local process E2E and opt-in live Copilot model E2E.
- `README.md`: runner modes, local security boundary, configuration and authentication.
- `context/plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md`: validation findings and delivery evidence.

**Decisions made**

- Docker remains the default. Local mode is direct process execution with Copilot filesystem and shell tools denied by default; this is tool policy, not an OS sandbox, because the process still has host-user permissions.
- ACP model configuration accepts the adapter’s option value or display name and sends the selected option value.

**Deviations from plan/task**

- One live Copilot ACP turn was run with the user-provided `MAI Code 2 Flash` model. Earlier attempts halted before prompt submission while diagnosing ACP model selection.

**Blockers encountered**

- Go cache writes outside the workspace prevented sandboxed lint package loading; rerunning lint with access to the existing Go cache passed. The project gate command reported that no gate is declared in `.sdt.yaml`; the full project check has previously recorded unrelated failures.

**Next steps**

- None for the configurable ACP runner. The known full-project-check findings remain recorded in the existing plan.
### Commit outcome — 2026-12-01

- **Commit**: `1298de5` — `feat(agent): add scoped workspaces and ACP modes`.
