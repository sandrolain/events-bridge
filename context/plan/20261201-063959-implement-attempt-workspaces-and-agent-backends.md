---
kind: plan
uid: 01a2301d-f754-7d06-b1fe-1ca7974ba503
summary: Implement an attempt-scoped filesystem workspace, then qualify an ACP Codex pilot and ADK API backend through the same file-operation policy.
objective: workspace-and-agent-integration
status: completed
created: 2026-12-01T05:39:59Z
updated: 2026-12-01T20:16:53Z
project: events-bridge
links:
  - analysis/20261201-061953-workspace-propagation-and-agent-integration.md

sources:
  - analysis/20261201-061953-workspace-propagation-and-agent-integration.md

analysis_id: 01a2300b-8cd2-7a8f-9412-f20994f4d012
agent: Codex
model: gpt-6.2
session: events-bridge ACP local-mode implementation
---
## Objective
Add an attempt-scoped workspace and shared event-artifact access for the agent backends. Integrate ADK and an ACP runner with configurable Docker (default) or direct local-process execution. ACP event-file tools remain mediated through MCP. Support macOS and Linux and return reviewed patches without mounting the host workspace into Docker containers.
## Constraints and assumptions

- Preserve the accepted settlement-free `RunnerInput` boundary and bridge-owned ACK/NAK.
- Keep the WorkspaceRef serializable and immutable. Keep credentials and resolver allowlists in local configuration.
- Workspace lifetime is per bridge attempt. Bridge owns cleanup across success, filter, error, cancellation, ACK failure and shutdown handoff.
- Agent file access uses an event-scoped artifact capability. MCP list/read/write handlers resolve logical `event://` URIs through the shared Workspace policy and audit; never expose backing-store paths.
- Do not mount the host workspace or Docker socket into the ACP container. Do not expose ACP filesystem/terminal callbacks, privileged mode, host paths or unreviewed patch application.
- Use the Docker CLI against a Docker-compatible Engine on macOS and Linux. On macOS, Colima may provide the runtime and should remain running across attempts; create and remove one container per ACP attempt. Do not start a fresh Lima VM per event.
- Optional `dockerContext` selects a Docker CLI context explicitly. If omitted, resolve the active context using `docker context show`. If the context or daemon cannot be resolved/reached, fail clearly; do not fall back silently or run the adapter on the host.
- The trusted bridge owns Docker CLI/API access. The ACP agent receives only the short-lived MCP endpoint and event-scoped authorization, plus the minimal Copilot credential required by the CLI.
- The feasibility pilot uses standard Docker networking and synthetic event artifacts. A provider-only egress policy is deferred.
- ADK Go is the user-selected API agent framework. Keep its explicit Workspace read/write tools and secret-reference behavior.
- Use the user-selected official `github.com/modelcontextprotocol/go-sdk`.
- Use standard library `os.Root` for local confinement where sufficient. Do not add a separate filesystem library unless a concrete gap remains.
- ACP execution mode is explicit (`docker` or `local`); Docker remains the default. Local mode starts a configured ACP command directly in a fresh temporary working directory and uses loopback MCP. It does not sandbox the child process: it has the host user identity and filesystem permissions. The event workspace path is never its working directory, but local agent tools may still access other host files.
## Out of scope
Cross-instance workspace transfer, object-store retention, HTTP asynchronous job endpoints, Git checkpoint/retry changes, general-purpose terminal access, unreviewed push or merge, supporting multiple concurrent agents within one attempt.

## Design contract

The bridge materializes the configured repository commit into a private workspace owned by the attempt. RunnerInput carries a controlled, event-scoped artifact capability. Snapshot files use opaque `event://` URIs and bounded list/read/write operations backed by the shared Workspace policy and audit. The original source payload is copied into memory as a separate read-only artifact at `event-data://<attempt-id>/data`; it is never materialized in the Git workspace or included in the patch. The separate URI scheme prevents collision with a snapshot file named `data`. Workspace consumers can read the original bytes directly; ACP exposes them as a binary MCP resource and a base64 `read_event_data` tool, while ADK uses the same base64 tool representation. Payload reads honor `MaxRead`; non-UTF-8 payload bytes are not converted into prompt text.

The bridge hosts one short-lived MCP Streamable HTTP endpoint per attempt, protected with a random bearer token. ACP runs as one per-attempt official GitHub Copilot CLI container managed by the Docker CLI. The Docker context is explicit when configured and otherwise resolved from docker context show; the daemon architecture selects linux/arm64 or linux/amd64. Context resolution and daemon failures are fail-closed. No host workspace, home directory or Docker socket is mounted into the container.

The OCI index is pinned to ghcr.io/github/copilot-cli:1.0.117@sha256:b0c9fef096b841c0ed1ad121b8d389b09eaf1f7995b40b0383668f523cc09146. The root filesystem is read-only, the process runs as uid 10001, all Linux capabilities are dropped, no-new-privileges is enabled, memory/CPU/PIDs are bounded, and private tmpfs mounts provide 512 MiB at /tmp and 1 GiB at /home/copilot. Colima on macOS uses host.lima.internal; Docker Desktop and Linux use host.docker.internal, with host-gateway mapping on Linux. Network egress remains unrestricted in this pilot. ACP filesystem and terminal callbacks are disabled; event files and the original payload are accessible only through the mediated artifact interfaces. The bridge computes a patch from observed workspace changes for review and then settles the message according to current policy.

The ADK adapter registers the shared read/write functions and a read-only event-data tool, and resolves API credentials through the existing secret-reference convention. Both adapters share prompt, cancellation, output, patch and settlement contracts. The official github.com/modelcontextprotocol/go-sdk is used for MCP.

For reproducible ACP end-to-end coverage, the opt-in Docker integration test builds a minimal scratch image containing a deterministic ACP fixture agent using the already-pinned ACP and MCP Go SDKs. The fixture connects to the actual per-attempt MCP HTTP endpoint, exercises list/read/write, binary payload access and a denied operation, then returns an ACP response; the test asserts patch content and digest. This verifies the container-to-host route and runner lifecycle without provider credentials or model usage. A live Copilot turn remains a separate opt-in check.

ACP `mode` selects either `docker` (default; pinned Copilot image and current hardening) or `local` (direct configured command plus args, defaulting to `copilot --acp`). Both modes share ACP/MCP/patch lifecycle. Local mode uses a new empty temp directory and binds the attempt MCP endpoint to loopback; it does not claim OS-level filesystem confinement and may access host files with the process user permissions. The Copilot automation client advertises `interactive:false` in ACP metadata.
## Phase 1 — Workspace and policy
**Goal:** Deliver an attempt-scoped workspace and reusable file policy through runner inputs.
**Depends on:** none.
**Covers:** Accepted local workspace contract and file-operation control.
- [x] Define a Git snapshot reference, local resolver and workspace owner with idempotent close. <!-- c1 -->
- [x] Attach the workspace capability to RunnerInput and preserve it across pipeline stages. <!-- c2 -->
- [x] Implement rooted read/write operations, allow rules, size limits and path/operation audit. <!-- c3 -->
- [x] Ensure acquired workspaces close on every terminal and cancellation path, including messages not forwarded by the cancellation relay. <!-- c4 -->
- [x] Verify stage-to-stage visibility, attempt isolation, traversal/symlink boundaries and cleanup after cancellation. <!-- c5 -->

## Phase 2 — ACP Codex pilot
**Goal:** Run the official Copilot CLI ACP adapter in a hardened Docker-compatible container, mediate event artifact access through MCP, and emit a reviewed patch.
**Depends on:** Phase 1 and ACP adapter qualification.
**Covers:** Accepted ACP-first backend order and isolated agent pilot.
- [x] Pin the proof ACP adapter and container image; resolve an explicit or active Docker context and record the process isolation contract. <!-- c6 -->
- [x] Implement session creation, prompt turn, cancellation and result collection for the proof adapter. <!-- c7 -->
- [x] Expose event-scoped snapshot list/read/write plus the original event payload as a read-only binary MCP resource and lossless tool; disable ACP filesystem and terminal callbacks. Run the ACP child in a hardened container with no workspace mount or Docker socket. <!-- c8 -->
- [x] Generate a patch from workspace changes and emit it for review without publishing it. <!-- c9 -->
- [x] Verify explicit and active contexts, unresolved context, unavailable daemon, snapshot and payload artifact policy, URI collision avoidance, binary fidelity, patch exclusion, host-filesystem isolation, cancellation, output bounds and patch integrity. Live ACP/MCP behavior remains a separate validation cell until a Copilot model call is authorized and can run. <!-- c27 -->
## Phase 3 — ADK Go backend
**Goal:** Add the API-key backend with the same prompt, workspace and patch contract.
**Depends on:** Phase 1. ACP compatibility investigation can proceed independently.
**Covers:** Accepted ADK Go choice and shared file policy.
- [x] Pin ADK Go after verifying current version, license, provider compatibility and API. <!-- c11 -->
- [x] Configure the selected provider/model and resolve API credentials through secret references. <!-- c12 -->
- [x] Register shared workspace read/write functions and a read-only event-data tool that returns lossless base64 bytes. <!-- c13 -->
- [x] Implement context cancellation, bounded output and reviewed patch collection. <!-- c14 -->
- [x] Verify the same filesystem policy matrix, binary payload access and API key non-disclosure to tools/logs. <!-- c15 -->
## Phase 4 — Validation
**Goal:** Verify delivery and documented boundaries for the supported inputs.
**Depends on:** Phases 1–3.
**Covers:** All accepted outcomes in this plan.
- [x] Verify Git snapshot inputs at initial commit, normal advance and rewritten history; name unsupported transition behavior. <!-- c16 -->
- [x] Verify cancellation and cleanup at workspace acquisition, each backend call and patch export. <!-- c17 -->
- [x] Run affected package tests, full project gate where available, and SDT reindex/lint. <!-- c18 -->
- [x] Update architecture and configuration docs for WorkspaceRef, backend configuration and filesystem permissions. <!-- c19 -->
- [x] Verify original source bytes are available as a read-only payload artifact, stay distinct from same-named snapshot files, round-trip through MCP/ADK access, and remain outside the Git patch. <!-- c28 -->
## Dependency graph
```text
             ┌── Phase 2 ACP ──┐
Phase 1 ─────┤                 ├── Phase 4 validation
             └── Phase 3 ADK ──┘
```

## Completion criteria
- Both backends produce a patch from the same commit snapshot.
- Both use the same authorization and audit implementation for snapshot file access.
- The original source payload is available as an exact, read-only event artifact and is excluded from workspace patches.
- A denied or out-of-root operation cannot modify host files.
- Cancellation and each terminal message outcome release workspace resources.
- Review output is bounded and contains only selected patch/result metadata.
- Verification commands and any unavailable ACP/provider integration cells are reported explicitly.
## Deviations

- **ACP proof adapter:** OpenCode ACP proved the protocol and selected `opencode/big-pickle`, but its own file tools bypassed Events Bridge callbacks. The current implementation replaces that host process with the official Copilot CLI container and MCP event-artifact tools.
- **Docker client:** The bridge invokes the installed Docker CLI rather than embedding a Docker Engine SDK. This uses the user's Docker CLI contexts, including Colima, without mounting the Docker socket into the agent container.
- **Image validation:** Verified the official multiarch OCI index digest and pulled the ARM64 variant. Inspected uid 10001, `/home/copilot`, and server-mode entrypoint. The pinned image successfully ran `copilot --version` under the runner's read-only/non-root/resource/tmpfs flags with `--network=none`; no model request was made.
- **Validation boundary:** Unit tests cover MCP authorization, virtual URI isolation, read/write policy, Docker context resolution/fail-closed behavior, platform selection and container flags. A live Copilot ACP turn through the container and MCP endpoint remains unverified because it would require a GitHub Copilot credential and model request; full MCP reachability through `host.lima.internal` also remains unverified.
- **Add**: The follow-up request required a collision-free, byte-preserving original payload artifact, added under `event-data://` and excluded from snapshot files and Git patches.
## Review

Verify-step protocol: each finding ends as **CONFIRMED**, **DISPROVED**,
**UNVERIFIED** or **DISCREPANT**, with evidence (command output, file path).
An independent pass validates findings; the author of the phase does not self-approve.

### Findings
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
### Gate
- **Passed in this session**: `GOCACHE="$PWD/context/tmp/go-cache" go test -count=1 ./src/connectors/acp ./src/connectors/adk ./src/connectors/git ./src/workspace ./src/bridge ./src/config ./src/message` — all seven packages passed.
- **Passed in this session**: `GOCACHE="$PWD/context/tmp/go-cache" task lint` — 0 issues.
- **Passed in this session**: `GOCACHE="$PWD/context/tmp/go-cache" task build` — application and all connector plugins built, including `acp.so` and `adk.so`.
- **Passed in this session**: `EVENTS_BRIDGE_OPENCODE_ACP_TEST=1 GOCACHE="$PWD/context/tmp/go-cache" go test -count=1 -run TestOpenCodeACPModelSelection -v ./src/connectors/acp` — OpenCode ACP v2.4.2 selected `opencode/big-pickle`, read `README.md` in its temporary Git snapshot, and returned the expected contents; audit contained materialization but no agent read callback.
- **Passed in this session**: `sdt context reindex --lint` — reindex and lint passed with two pre-existing plan warnings unrelated to this plan.
- **Full project gate (earlier run)**: not green. The full tests timed out in `src/connectors/grpc` (`TestGRPCSource_SendEvent`, `TestGRPCSource_StreamEvents`) and `src/connectors/plugin/manager` (`TestPluginStartManagedProcess`); `task test` also reported `4:2 not a valid test operator: 0`; Hadolint reported existing Dockerfile findings at lines 67 and 76. See the worklog for this session.
- **Acceptance pending**: OpenCode process filesystem confinement. The read-only ACP probe demonstrated that internal file operations bypass the bridge callback policy; no OS sandbox is configured. See the linked open question.
- **Passed in this session**: focused tests for `./src/connectors/acp ./src/connectors/adk ./src/connectors/git ./src/workspace ./src/bridge ./src/config ./src/message` — all seven packages passed after final Docker image/platform changes.
- **Passed in this session**: `GOLANGCI_LINT_CACHE="$PWD/context/tmp/golangci-lint-cache" GOCACHE="$PWD/context/tmp/go-cache" task lint` — 0 issues.
- **Passed in this session**: `GOCACHE="$PWD/context/tmp/go-cache" task build` — app and all plugins built.
- **Passed in this session**: official Copilot CLI image metadata, multiarch index digest, ARM64 variant and hardened offline `copilot --version` launch verified through Colima.
- **Unverified**: end-to-end ACP initialize/session/model turn, container-to-host MCP HTTP reachability, cancellation against a live container, and model-produced patch integrity.

2026-12-01T13:06:15Z (sdt agent gate) — excluded
Schema: 1; revision: b5f31c8eb9a8dc6587aec9434a67778b9252440d; dirty: true; config SHA-256: d5eef86de366041891b03cabdd0e400478ef99549e5d7f0929a696eda6774adc
- **Historical entries above**: the OpenCode probe findings document the superseded prototype. Its filesystem-confinement acceptance item is not the current adapter criterion; the live Copilot ACP/MCP turn, container route, cancellation, and model-produced patch remain unverified as noted above.
- **Passed, deterministic ACP container E2E**: `EVENTS_BRIDGE_DOCKER_E2E=1 go test -tags=integration -count=1 -run TestACPContainerMCPWorkspaceEndToEnd -v ./src/connectors/acp` on Colima. It exercised ACP initialize/session/prompt, MCP list/read/write and policy denial, callback denial, patch digest, cancellation, and container cleanup without a Copilot model call. The earlier unverified entry is narrowed to the official Copilot provider/model turn.

2026-12-01T15:17:41Z (sdt agent gate) — excluded
Schema: 1; revision: b5f31c8eb9a8dc6587aec9434a67778b9252440d; dirty: true; config SHA-256: d5eef86de366041891b03cabdd0e400478ef99549e5d7f0929a696eda6774adc
- **Passed in this session**: `go test -count=1 ./src/connectors/acp`; local ACP integration E2E; Copilot CLI live ACP E2E using `MAI Code 2 Flash`; Docker ACP E2E on Colima.
- **Passed in this session**: `task lint` and `golangci-lint run --build-tags=integration ./src/connectors/acp` — 0 issues.
- **Passed in this session**: `task build` — application and all connector plugins built.
- **Passed in this session**: `sdt context reindex --lint` — reindex and lint passed with two pre-existing derived-plan warnings.
- `sdt agent gate --record --plan ...` reported `no gate declared: add a gate: list to .sdt.yaml`; the attempted gate run was recorded. No AGENTS.md or .sdt.yaml changes were made.
- **Passed, continuation**: `task test` passed for all `./src/...` packages; `go test -tags=integration -count=1 -run=^TestACPLocalProcessMCPWorkspaceEndToEnd$ -v ./src/connectors/acp` passed; `golangci-lint run ./src/...` reported 0 issues; the Trivy filesystem scan passed with an explicit 15-minute timeout. Payload-specific `readWorkspaceEventData` coverage is 100%.
- **Coverage**: full-suite package coverage is workspace 73.8%, bridge 88.9%, ACP 32.3%, ADK 71.4%; workspace, ACP and ADK remain below the 80% target despite the payload-path tests.
- **Gate remains not green**: `task check` stopped at Trivy’s default 5-minute timeout. `task licenses` returned success but go-licenses v2.0.1 rejected the Taskfile’s `--disallowed_types` identifiers and printed a warning before generating the CSV. `task hadolint` fails on `docker/Dockerfile:67 DL3066` and `:76 DL3025`. Live Copilot/provider and Docker E2E were not rerun in this continuation.
