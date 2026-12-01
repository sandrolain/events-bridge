---
kind: questions
uid: 01a23076-37b8-742d-a4d0-d4a5e770bc34
summary: ACP adapter identity and its isolation guarantees are required before the ACP process can be qualified.
status: blocked
created: 2026-12-01T07:16:23Z
updated: 2026-12-01T11:13:14Z
sources:
  - plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md
  - analysis/20261201-090959-secure-acp-filesystem-access-and-process-isolation.md
  - research/20261201-090828-acp-filesystem-mediation-and-process-sandbox-options.md
project: events-bridge
---
## Open questions

### Q1: Which ACP adapter and model should be used for the proof?

- **Status**: resolved
- **Answered**: 2026-12-01 by the user
- **Answer**: Use `opencode acp` with `opencode/big-pickle` as the proof adapter/model.
- **Verification**: OpenCode v2.4.2 selected the configured model through ACP. A real prompt asked it to read `README.md` in a temporary Git snapshot. The model returned the file contents, while bridge audit recorded snapshot materialization only and no agent read callback.
- **Evidence**: `EVENTS_BRIDGE_OPENCODE_ACP_TEST=1 go test -count=1 -run TestOpenCodeACPModelSelection -v ./src/connectors/acp`; see the active plan and research note.

### Q2: Which filesystem-control path should qualify production ACP?

- **Status**: resolved
- **Raised**: 2026-12-01 by Codex after the ACP probe and primary-source research
- **Answered**: 2026-12-01 by the user
- **Answer**: Use MCP-mediated access to event-scoped artifacts for ACP, and support macOS and Linux. Artifact IDs or logical names are resolved by the bridge and do not expose backing-store paths. OpenCode remains the protocol/model proof adapter; this answer does not select it as the production ACP agent.
- **Verification**: The prior OpenCode run proved its internal file tool bypasses ACP client callbacks. The current direction exposes bridge-owned MCP tools backed by the event workspace and separately requires process isolation on both target OSes.
- **Evidence**: `context/analysis/20261201-090959-secure-acp-filesystem-access-and-process-isolation.md`; `context/research/20261201-090828-acp-filesystem-mediation-and-process-sandbox-options.md`; captured SDK sources under `context/refs/mcp/`.

### Q3: Which Go MCP SDK should the bridge use?

- **Status**: resolved
- **Raised**: 2026-12-01 by Codex during dependency evaluation
- **Confidence without an answer**: high that both shortlisted libraries support the required Go version and useful transports; API and dependency acceptance are user decisions.
- **Blocks**: adding the MCP server dependency.
- **Options**:
  1. Use the official `github.com/modelcontextprotocol/go-sdk` v1.9.0 (recommended; current spec support and typed API).
  2. Use `github.com/mark3labs/mcp-go` v1.7.0 (MIT license and mature transport/tool API).
- **Answered**: 2026-12-01 by the user
- **Answer**: Use the official `github.com/modelcontextprotocol/go-sdk`. The evaluated version is v1.9.0.

### Q4: Which process sandbox should support macOS and Linux?

- **Status**: resolved
- **Raised**: 2026-12-01 after the user selected both target operating systems
- **Answered**: 2026-12-01 by the user
- **Answer**: Use the Docker Engine API through the Docker Go client. Support Docker Engine on Linux and Colima's Docker runtime on macOS; create one container per ACP attempt while reusing the long-running daemon. An optional `dockerContext` names the context explicitly; when absent, resolve the active Docker CLI context. Return an error if context/endpoint resolution or daemon connection fails; never fall back silently or run the ACP process on the host. Do not mount the workspace or Docker socket into the agent container.
- **Verification**: Local branch `filesystem-apis`, commit `8544a35`, contains a DockerRunner using `client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())`. Current host context `colima` resolves to the Colima Docker socket. Go SDK `FromEnv` does not select the active CLI context, so endpoint resolution must be explicit. The current Colima instance is stopped; no startup time was measured.
- **Evidence**: `context/analysis/20261201-090959-secure-acp-filesystem-access-and-process-isolation.md`; [Colima](https://github.com/abiosoft/colima); [Lima](https://github.com/lima-vm/lima).
