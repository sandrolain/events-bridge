---
kind: worklog
uid: 01a231d6-9fe1-722d-bd99-e6440dd2d6a6
summary: Added and ran a Docker-backed ACP/MCP integration test that verifies event file policy, patch integrity, cancellation, and container cleanup without model-provider usage. Fixed MCP host-header rejection for Colima gateway traffic while keeping bearer authentication mandatory.
context: The user asked whether a complete functioning ACP end-to-end test could be implemented.
agent: Codex
created: 2026-12-01T13:41:18Z
updated: 2026-12-01T13:41:37Z
project: events-bridge
links:
  - plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md

sources:
  - plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md
---
## 2026-12-01 14:41 — Deterministic ACP container E2E

- **Actor**: Codex
- **Plan ref**: `plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md`

**Summary**

Added an opt-in Docker integration test that runs a deterministic ACP agent inside a scratch container and connects it to the real per-attempt MCP HTTP endpoint. The test verifies artifact listing/read/write, policy denial, ACP filesystem callback denial, patch digest, cancellation, and container cleanup without model-provider credentials or requests.

**Changes made**

- `src/connectors/acp/acprunner_integration_test.go`: Docker-backed ACP/MCP end-to-end coverage and test image build.
- `src/connectors/acp/testdata/e2eagent/`: deterministic ACP agent using the already-pinned ACP and MCP SDKs.
- `src/connectors/acp/testdata/dockerlogshim/`: test-only stderr capture for useful Docker fixture diagnostics.
- `src/connectors/acp/mcp.go`: allow Docker host-gateway Host headers through the SDK handler while retaining mandatory outer bearer authentication.
- `README.md`: documented the command and its no-model cost boundary.

**Decisions made**

- Keep the E2E opt-in under Go's `integration` build tag and `EVENTS_BRIDGE_DOCKER_E2E=1`; it builds a `FROM scratch` fixture image locally and uses the configured/active Docker context.
- Keep live Copilot provider validation separate so a deterministic check cannot spend provider quota.

**Deviations from plan/task**

- The first real Colima run exposed the MCP SDK's localhost host-header protection rejecting Docker gateway traffic with HTTP 403. Disabled only that SDK protection for this endpoint; the random per-attempt bearer token remains checked before MCP handles requests.

**Validation**

- **passed** — `EVENTS_BRIDGE_DOCKER_E2E=1 go test -tags=integration -count=1 -run TestACPContainerMCPWorkspaceEndToEnd -v ./src/connectors/acp` on Colima. Both the MCP policy/patch and live-container cancellation subtests passed; no fixture container remained afterward.
- **passed** — affected package tests for ACP, workspace, bridge, config, and message.
- **passed** — `task lint` (0 issues) and `task build`.
- The test did not invoke Copilot CLI with a model, so official-provider live behavior remains unverified.

**Next steps**

- Run the separate live Copilot ACP/model qualification only when a valid credential and explicit authorization for provider usage are available.

**Signal review**

- `none`; the SDK host-header behavior and mitigation are documented in the code and this worklog.
