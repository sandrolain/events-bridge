---
kind: analysis
uid: 01a230a7-4ade-7d06-8481-87f3355ce5ab
title: Secure ACP filesystem access and process isolation
summary: Compare ACP callback mediation, OpenCode MCP/policy controls and OS-level sandbox options. Recommend a layered path for the active workspace integration without selecting the deployment runtime.
objective: workspace-and-agent-integration
categories:
  - research
status: active
created: 2026-12-01T08:09:59Z
updated: 2026-12-01T10:54:40Z
project: events-bridge
links:
  - analysis/20261201-061953-workspace-propagation-and-agent-integration
  - research/20261201-090828-acp-filesystem-mediation-and-process-sandbox-options
  - plan/20261201-063959-implement-attempt-workspaces-and-agent-backends
  - questions/20261201-081623-acp-adapter-selection-and-sandbox-contract

sources:
  - analysis/20261201-061953-workspace-propagation-and-agent-integration.md
  - research/20261201-090828-acp-filesystem-mediation-and-process-sandbox-options.md
---
## Prior art

- [[20261201-061953-workspace-propagation-and-agent-integration.md]] — The active integration analysis defines the workspace capability and ACP/ADK goal; this follow-up narrows the unresolved ACP filesystem boundary.
- [[../research/20261201-090828-acp-filesystem-mediation-and-process-sandbox-options.md]] — Primary-source captures and facts for this analysis.
## Problem statement

The ACP runner advertises v1 client filesystem callbacks and confines those callbacks through `Workspace`, but it launches the adapter as a normal child process under the bridge service account. The OpenCode ACP probe showed that OpenCode can read the attempt snapshot using its own internal tool without invoking a bridge file callback. The existing runner has no OS process sandbox. The design must distinguish per-operation policy/audit from process-level host confinement.

**Expected outcome**: information-only. The `research` category does not create an implementation plan; the user must select an adapter/isolation direction before implementation scope is updated.

## Current state

- `src/connectors/acp/` negotiates ACP protocol v1 through `github.com/coder/acp-go-sdk v0.20.0`, handles client `fs/*` calls through the workspace capability, denies ACP terminal calls and cancels ACP permission requests. The child process gets the workspace as its working directory and an environment allowlist; it is not OS-sandboxed.
- ACP v1 offers optional client filesystem methods. The protocol requires the client to check each operation itself and says permission requests do not replace those checks. It does not require every agent file operation to use those methods. (context/refs/web/research/20261201-080311-acp-filesystem-isolation/file-system-agent-client-protocol.md; context/refs/web/research/20261201-080311-acp-filesystem-isolation/tool-calls-agent-client-protocol.md)
- ACP v2 removes client-side filesystem and terminal methods, citing inconsistent implementation, and recommends exposing client tools over MCP. The installed Go SDK supports v1 only. (context/refs/web/research/20261201-080311-acp-filesystem-isolation/migrating-from-v1-agent-client-protocol.md; local module `constants_gen.go`)
- OpenCode ACP v2.4.2 negotiated v1, selected `opencode/big-pickle`, and read `README.md` in the test snapshot without a bridge read callback. This is a runtime observation, also recorded in the active plan.
- OpenCode config offers managed, higher-precedence hard-deny policies. Its default permits all tool actions and external-directory access; its shell tool retains host filesystem, process and network authority. These are tool policies, not an OS boundary. (context/refs/web/research/20261201-080311-acp-filesystem-isolation/permissions-opencode.md; context/refs/web/research/20261201-080311-acp-filesystem-isolation/policies-opencode.md; context/refs/web/research/20261201-080311-acp-filesystem-isolation/config-opencode.md)
- OpenCode accepts MCP servers in an ACP session. A bridge-owned local MCP server is a candidate route to reuse the existing workspace methods; it is not implemented or tested. (context/refs/web/research/20261201-080311-acp-filesystem-isolation/acp-opencode.md)
- On this macOS host, `man sandbox-exec` labels `sandbox-exec` deprecated. Apple App Sandbox uses code-signed entitlements and child inheritance, so it would require packaging work for this service and its external CLI. On Linux, Landlock, Bubblewrap and OCI containers provide different filesystem/process restrictions and require platform/runtime qualification. (local macOS manual; context/refs/web/research/20261201-080311-acp-filesystem-isolation/enabling-app-sandbox.md; context/refs/web/research/20261201-080311-acp-filesystem-isolation/landlock-unprivileged-access-control-the-linux-kernel-documentation.md; context/refs/web/research/20261201-080311-acp-filesystem-isolation/bubblewrap-readme-md-at-main-containers-bubblewrap-github.md; context/refs/web/research/20261201-080311-acp-filesystem-isolation/seccomp-security-profiles-for-docker-docker-docs.md)

## Constraints

- Preserve `Workspace` as the single bridge-owned read/write policy and audit implementation.
- Do not expose host repository paths, broad home directories, Docker sockets, terminal access or unreviewed patch application to an agent.
- The model backend requires outbound network to its provider. Filesystem confinement alone does not constrain network exfiltration.
- Do not count ACP capability advertisement, prompt instructions or `session/request_permission` as process isolation.

## Assumptions & Unknowns

- **High confidence**: the currently installed OpenCode ACP build uses an internal file tool for its read path; the real probe observed no bridge read event.
- **Medium confidence**: a managed OpenCode policy can disable every built-in filesystem, shell and integration route while leaving only a bridge MCP server. The documented policy model supports hard denial, but this exact adapter/configuration combination has not been tested against v2.4.2.
- **High confidence**: `sandbox-exec` is deprecated on this host; this comes from its local man page, not an Apple-supported production recommendation.
- **Low confidence / decision registered**: the production deployment OS and available container runtime are unknown. This changes which process sandbox can be implemented and operated; see `context/questions/20261201-081623-acp-adapter-selection-and-sandbox-contract.md`.

## Non-goals

- Implementing a sandbox or MCP server in this research step.
- Claiming shell/tool permission rules are an OS security boundary.
- Selecting a production OS, container runtime, network egress policy or credential delivery mechanism without the user.

## Investigation

- Read the versioned ACP v1/v2 specifications → v1 callbacks are client capability methods with client-owned checks; v2 removes them and points to MCP tools.
- Ran OpenCode ACP with Big Pickle against a temporary Git snapshot → model read succeeded, bridge file callback did not run.
- Reviewed OpenCode permissions, policy precedence and ACP MCP support → a managed policy can hard-deny native tools, while MCP can expose narrow tools; this gives a testable app-level mediation path but not process confinement.
- Read local `sandbox-exec` man page → command is explicitly deprecated; ruled out as a production implementation choice.
- Compared supported platform mechanisms → Linux options are Landlock (kernel ABI-dependent), Bubblewrap (low-level namespace/mount builder) and containers; macOS App Sandbox requires signed entitlement/package integration. No runtime was implemented or tested.
- Searched all local Git refs for Docker client use -> branch `filesystem-apis` contains commit `8544a35 feat(docker): implement DockerRunner and tests`, with `src/connectors/docker/dockerrunner.go` using `github.com/docker/docker/client`, `client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())`. No Docker client runner exists on the current `main` branch; current runtime references are integration tests via Testcontainers.
- Inspected the installed Docker SDK source and CLI configuration -> the CLI currently selects context `colima` at `unix:///Users/sandrolain/.colima/default/docker.sock`; Go SDK `client.FromEnv` reads `DOCKER_HOST` and does not resolve the selected CLI context. The DockerRunner pattern therefore needs explicit endpoint/context resolution or a `DOCKER_HOST` value to connect to Colima.
- Checked local runtime state -> Colima 0.10.3 and `limactl` are installed, but Colima is stopped and Lima reports no instance. No cold-start timing was measured. Inference: keeping Colima running and creating a disposable Docker container per attempt avoids paying a Lima VM boot on every event; this requires Colima's Docker runtime (not its containerd mode).

## Design decisions

- **Use event-scoped logical artifacts for every agent backend**: runners receive references scoped to the current event/attempt and use a bridge-owned artifact API such as list/read/write by opaque artifact ID. A provider resolves those references to disk, memory, object storage, or a remote source. Logical names may be shown to the model; host absolute paths, backing-store details, and unrestricted path resolution stay inside the bridge.
- **Use MCP as the ACP artifact interface**: bridge-hosted MCP tools resolve artifact IDs through the shared Workspace policy and audit. Do not rely on optional ACP filesystem callbacks. OpenCode remains the protocol/model proof adapter; the user has not selected it as the production ACP agent.
- **Use a Docker-compatible Engine API process boundary on macOS and Linux**: create one hardened container per ACP attempt and reuse the long-running daemon. On macOS, Colima may provide the Docker runtime; on Linux, use Docker Engine. Do not start a fresh Lima VM per event. The user selected this route; no container launch has yet been implemented or measured.
- **Resolve Docker context explicitly or from the active CLI context**: the optional `dockerContext` config selects the name; when absent, resolve the active local Docker CLI context. Fail with an actionable error if the context/endpoint cannot be resolved or the daemon is unreachable. The older `DockerRunner` on branch `filesystem-apis` uses `client.FromEnv`, which does not resolve CLI contexts by itself.
- **Keep the Docker API boundary in the trusted bridge**: do not mount the host workspace, host home or Docker socket into the ACP container. Provide only a short-lived, event-scoped MCP endpoint and minimal provider credentials. Deny native file/search/shell/subagent/plugin and unrelated MCP tools in the proof adapter policy; confirm the actual runtime tool surface.
- **Treat process confinement and tool mediation as separate controls**: MCP provides per-operation event policy and audit. The container restricts the ACP process from host files. Neither prompt instructions nor ACP callbacks replace these controls.
- **The MCP Go SDK is still unselected**: the user must choose from the linked shortlist before that dependency is added.
## Options considered

### Option A: ACP v1 callback adapter plus OS process sandbox

- **Description**: Use an ACP v1 adapter that routes file operations through client `fs/read_text_file` and `fs/write_text_file`. Keep those callbacks backed by `Workspace`; run the adapter under a platform sandbox with the attempt directory as its only writable project data. Keep terminal disabled. Use network egress policy appropriate to the provider.
- **Pros**: Reuses the current connector and `Workspace` audit; matches the protocol version in the current Go SDK; minimal new tool surface.
- **Cons**: Adapter behavior must be qualified; ACP callbacks alone do not prevent adapter-local filesystem tools or child processes. Sandbox wrapper, credentials and provider network policy are platform-dependent.
- **Effort/risk**: Medium after deployment OS and adapter are selected; fail closed if a required sandbox is unavailable.
- **Outcome**: proposed (recommended default for production ACP).

### Option B: OpenCode ACP with bridge MCP tools, managed policies and OS sandbox

- **Description**: Pass a per-attempt local MCP server in `session/new`, backed only by the existing `Workspace` read/write methods. Install an authoritative managed policy that hard-denies OpenCode native file/search/shell tools, subagents, plugins and unrelated MCP integrations. Run OpenCode in a process sandbox and validate allow/deny/audit behavior.
- **Pros**: Keeps the user-selected OpenCode and Big Pickle; aligns with ACP v2’s MCP tool direction; file calls can share bridge policy/audit.
- **Cons**: Adds an MCP server/library or protocol implementation, OpenCode-version-specific policy, sandbox/runtime setup, auth handoff and more operational configuration. The complete route is not yet demonstrated.
- **Effort/risk**: High; a policy or tool-list gap reopens a direct filesystem route, so acceptance needs explicit bypass tests and managed configuration.
- **Outcome**: proposed (only if OpenCode is required as a production adapter).

### Option C: OpenCode permission rules and ACP permission callbacks without an OS sandbox

- **Description**: Add `ask`/`deny` rules and answer ACP permission requests in the bridge, while leaving the adapter as a normal child process.
- **Pros**: Smaller setup and can reject tool calls that OpenCode chooses to ask about.
- **Cons**: Requests are optional; the real internal read bypassed the callback. Permission rules do not restrict arbitrary process filesystem access and project/user configuration may differ.
- **Effort/risk**: Low effort, insufficient for host filesystem confinement.
- **Outcome**: rejected (does not satisfy the existing bypass-isolation acceptance criterion).

### Option D: macOS `sandbox-exec` as the durable process wrapper

- **Description**: Launch OpenCode with a Seatbelt profile through `/usr/bin/sandbox-exec`.
- **Pros**: Present on the current Mac and can be explored for a local experiment.
- **Cons**: The host manual explicitly marks the command deprecated; it is not a durable supported production dependency.
- **Effort/risk**: Low prototype cost, high maintenance/compatibility risk.
- **Outcome**: rejected (deprecated on the current host).

## Risks and unknowns

- The deployment OS/runtime and whether OpenCode must be the production ACP adapter remain user decisions in the linked question document; this analysis does not contain open decision points.
- OpenCode managed policies and MCP-only tool routing need a runtime test before they can be accepted.
- Linux Landlock requires checking kernel ABI support; Bubblewrap requires namespace support; container mode requires an operational runtime. macOS App Sandbox requires a signed, packaged host and correctly inherited child process entitlements.
- Provider credentials must not be exposed as writable files in the sandbox. Model-provider egress can still carry workspace data unless separately controlled.
- No new library has been selected. If Option B is chosen, shortlist maintained Go MCP libraries and compare local stdio lifecycle/support before asking approval to add one.

## Evidence / sources

- `research/20261201-090828-acp-filesystem-mediation-and-process-sandbox-options.md` — facts and 14 verified captures; local `sandbox-exec` manual evidence.
- `plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md` — real OpenCode read-only probe and active acceptance boundary.
- `analysis/20261201-061953-workspace-propagation-and-agent-integration.md` — originating workspace and backend objective.
