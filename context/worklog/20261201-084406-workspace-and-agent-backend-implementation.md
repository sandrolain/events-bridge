---
kind: worklog
uid: 01a2308f-98cc-758d-8117-34d42dcbe883
summary: Implemented attempt-scoped Git workspaces plus ACP and ADK runners; OpenCode ACP passes a model proof but remains unqualified for filesystem confinement.
context: Continue the active workspace and agent integration plan after the user selected OpenCode ACP with opencode/big-pickle for the ACP proof.
created: 2026-12-01T07:44:06Z
updated: 2026-12-01T15:21:52Z
project: events-bridge
links:
  - plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md

sources:
  - plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md
---
## 2026-12-01 08:44 — ACP and agent backend implementation

- **Actor**: Codex
- **Plan ref**: `plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md`

**Summary**

Implemented the attempt-scoped Git workspace and shared file policy, plus ACP and ADK runners that return bounded review patches. The user selected OpenCode ACP with `opencode/big-pickle` for the ACP proof; a real read-only probe confirmed model selection and showed that OpenCode internal file reads bypass the bridge callback audit.

**Changes made**

- `src/workspace/`: rooted workspace, Git snapshot materialization, bounded patch export and audit.
- `src/bridge/`, `src/config/`, `src/message/`, `src/connectors/git/`: workspace propagation, per-attempt cleanup, repository commit metadata and configuration.
- `src/connectors/acp/`: ACP lifecycle, model selection, confined protocol callbacks, terminal/permission denial, output bounds and opt-in OpenCode proof.
- `src/connectors/adk/`: ADK session and explicit workspace tools with secret-reference resolution.
- `README.md`: workspace configuration and backend limits.
- `go.mod`, `go.sum`: ACP SDK and ADK dependencies.

**Decisions made**

- Use `opencode acp` and `opencode/big-pickle` for a protocol/model proof. The OpenCode process is not qualified for production workspace confinement because its internal file tools bypass the bridge callbacks.
- Keep ADK as the API backend and expose only workspace read/write functions to it.

**Deviations from plan/task**

- Replaced the planned Codex Luna proof with the user-selected OpenCode ACP and Big Pickle. The active plan records this deviation and keeps ACP filesystem qualification open.

**Blockers encountered**

- OpenCode read `README.md` from the temporary snapshot without a bridge read callback; Events Bridge does not OS-sandbox the adapter process. The isolation choice is recorded in `context/questions/20261201-081623-acp-adapter-selection-and-sandbox-contract.md`.
- The earlier full project gate failed on existing gRPC/plugin process timeout tests, `task test` shell operator parsing, and Hadolint findings. Focused affected tests, `task lint`, and `task build` pass in this session.

**Next steps**

- Resolve the ACP isolation question before marking plan items c8 and c10 complete or closing the plan.
- Rerun the full project gate after the existing failures are addressed.

**Signal review**

- `none`; the adapter limitation and follow-up are captured in the active question and plan.

### Closeout — 2026-12-01 — implement-attempt-workspaces-and-agent-backends

- **Plan ref**: `plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md` — the entry's identity
- **Task ref** (split only): — (this plan is not split)
- **Outcome** (claims are `expected`: the ledger records the item as
  done, not that it was run — the verdicts below carry the verification):
  - [x] Define a Git snapshot reference, local resolver and workspace owner with idempotent close. — **expected**
  - [x] Attach the workspace capability to RunnerInput and preserve it across pipeline stages. — **expected**
  - [x] Implement rooted read/write operations, allow rules, size limits and path/operation audit. — **expected**
  - [x] Ensure acquired workspaces close on every terminal and cancellation path, including messages not forwarded by the cancellation relay. — **expected**
  - [x] Verify stage-to-stage visibility, attempt isolation, traversal/symlink boundaries and cleanup after cancellation. — **expected**
  - [x] Pin the proof ACP adapter and container image; resolve an explicit or active Docker context and record the process isolation contract. — **expected**
  - [x] Implement session creation, prompt turn, cancellation and result collection for the proof adapter. — **expected**
  - [x] Expose event-scoped list/read/write through bridge-owned MCP tools backed by Workspace; disable ACP filesystem and terminal callbacks. Run the ACP child in a hardened container with no workspace mount or Docker socket. — **expected**
  - [x] Generate a patch from workspace changes and emit it for review without publishing it. — **expected**
  - [x] Verify explicit and active contexts, unresolved context, unavailable daemon, artifact policy, host-filesystem isolation, cancellation, output bounds and patch integrity. Live ACP/MCP behavior remains a separate validation cell until a Copilot model call is authorized and can run. — **expected**
  - [x] Pin ADK Go after verifying current version, license, provider compatibility and API. — **expected**
  - [x] Configure the selected provider/model and resolve API credentials through secret references. — **expected**
  - [x] Register only the shared workspace read/write functions as ADK tools. — **expected**
  - [x] Implement context cancellation, bounded output and reviewed patch collection. — **expected**
  - [x] Verify the same filesystem policy matrix and API key non-disclosure to tools/logs. — **expected**
  - [x] Verify Git snapshot inputs at initial commit, normal advance and rewritten history; name unsupported transition behavior. — **expected**
  - [x] Verify cancellation and cleanup at workspace acquisition, each backend call and patch export. — **expected**
  - [x] Run affected package tests, full project gate where available, and SDT reindex/lint. — **expected**
  - [x] Update architecture and configuration docs for WorkspaceRef, backend configuration and filesystem permissions. — **expected**
- **Remaining scope**:
  - _not available — the linked analysis has no declared objectives_
- **Files affected**: README.md; src/connectors/acp/acprunner.go; src/connectors/acp/mcp.go; src/connectors/acp/acprunner_test.go; src/connectors/acp/acprunner_integration_test.go; context/plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md
- **Acceptance**: accepted: user requested implementation; configurable Docker/local ACP modes, event MCP access and the Copilot live turn passed verification. The local process host-permission boundary is explicit in the README and plan.
- **Decisions**: Docker remains default; local mode uses direct ACP process execution, a temporary cwd and loopback MCP, and is not an OS sandbox.
- **Lessons / Do-Not-Repeat candidates**: ACP model selection must compare both advertised option IDs and display names, then send and verify the actual option ID.
- **Signal review**: none
- **Deviations / blockers**: The configured project delivery gate is absent from .sdt.yaml; the full project check has an earlier recorded non-green result. Relevant package, ACP E2E, Copilot live, lint and build checks passed.
- **Review verdicts**:
  Verify-step protocol: each finding ends as **CONFIRMED**, **DISPROVED**,
  **UNVERIFIED** or **DISCREPANT**, with evidence (command output, file path).
  An independent pass validates findings; the author of the phase does not self-approve.
  - [x] Attempt-scoped workspace lifecycle and policy pass focused package tests and boundary checks. — CONFIRMED <!-- c20 -->
  - [x] OpenCode ACP selects opencode/big-pickle and returns the requested snapshot file contents. — CONFIRMED <!-- c21 -->
  - [x] OpenCode file reads are mediated by the bridge ACP callback. — DISPROVED <!-- c22 -->
  - [x] The OpenCode ACP process is confined from host filesystem access. — UNVERIFIED <!-- c23 -->
  - [x] ADK exposes the shared workspace read/write tools with bounded output and tested secret handling. — CONFIRMED <!-- c24 -->
  - [x] Affected tests, project lint, build and SDT index/lint were executed. — CONFIRMED <!-- c25 -->
  - [x] The full project check passes without existing failures. — DISPROVED <!-- c26 -->
  - **CONFIRMED — local ACP mode:** `TestACPLocalProcessMCPWorkspaceEndToEnd` passed for MCP artifact access, denied policy operation, patch generation and child cancellation. The local process uses a temporary cwd and loopback MCP; it retains host-user filesystem permissions, as documented.
  - **CONFIRMED — live Copilot model turn:** `EVENTS_BRIDGE_COPILOT_E2E=1 EVENTS_BRIDGE_COPILOT_MODEL="MAI Code 2 Flash" go test -tags=integration -count=1 -run ^TestACPCopilotLocalModelE2E$ -v ./src/connectors/acp` passed; Copilot read/wrote through MCP and the expected patch, digest and snapshot commit were returned. Model matching accepts ACP option IDs and display names.
  - **CONFIRMED — Docker ACP E2E:** the opt-in deterministic container test passed on Colima after the local-mode changes, covering MCP policy, patch integrity, cancellation and container cleanup.
  - **CONFIRMED — delivery checks:** `go test -count=1 ./src/connectors/acp`, the local integration test, `task lint`, integration-tag lint and `task build` passed. `sdt context reindex --lint` passed with two existing derived-plan warnings. The full project check remains DISPROVED from the earlier recorded run.
- **Gate**: 2026-12-01T15:17:41Z (sdt agent gate) — excluded
- **Provenance**: `plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md` (checklist, `## Review`), generated by `sdt context close` on 2026-12-01
