---
kind: research
uid: 01a230a5-e787-76e1-a4df-12e7f1a7e5d6
title: ACP filesystem mediation and process sandbox options
summary: Primary-source research compares ACP v1/v2 file access, OpenCode permission controls, and macOS/Linux process sandbox mechanisms. It identifies a layered route for preserving per-call workspace policy.
subject: Which ACP and OS-level controls can restrict agent file access to the attempt workspace while preserving per-operation audit and model-provider network access?
context: Requested evaluation of safer ACP file access and agent process sandboxing after the OpenCode proof bypassed bridge filesystem callbacks.
status: active
created: 2026-12-01T08:08:28Z
updated: 2026-12-01T08:13:09Z
project: events-bridge
links:
  - prompts/20261201-090230-evaluate-acp-filesystem-mediation-and-process-sandbox-options.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/file-system-agent-client-protocol.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/tool-calls-agent-client-protocol.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/overview-agent-client-protocol.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/migrating-from-v1-agent-client-protocol.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/acp-opencode.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/permissions-opencode.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/policies-opencode.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/config-opencode.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/landlock-unprivileged-access-control-the-linux-kernel-documentation.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/seccomp-security-profiles-for-docker-docker-docs.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/bubblewrap-readme-md-at-main-containers-bubblewrap-github.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/enabling-app-sandbox.md
  - analysis/20261201-090959-secure-acp-filesystem-access-and-process-isolation

sources:
  - prompts/20261201-090230-evaluate-acp-filesystem-mediation-and-process-sandbox-options.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/file-system-agent-client-protocol.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/tool-calls-agent-client-protocol.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/overview-agent-client-protocol.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/migrating-from-v1-agent-client-protocol.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/acp-opencode.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/permissions-opencode.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/policies-opencode.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/config-opencode.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/landlock-unprivileged-access-control-the-linux-kernel-documentation.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/seccomp-security-profiles-for-docker-docker-docs.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/bubblewrap-readme-md-at-main-containers-bubblewrap-github.md
  - refs/web/research/20261201-080311-acp-filesystem-isolation/enabling-app-sandbox.md
---
## Subject

Which ACP and OS-level controls can restrict agent file access to the attempt workspace while preserving per-operation audit and model-provider network access?

## Method

Retrieved 2026-12-01. Seeded an auditable research run with official ACP, OpenCode, Apple, Linux kernel, Docker and bubblewrap sources. `sdt research fetch` used the crawldown pipeline; all 14 captured URLs passed `sdt research verify`. No paid search provider was used. Search results were used only to locate primary-source URLs. Also checked the local macOS `man sandbox-exec` and `sandbox-exec -h`; the manual identifies the command as deprecated and is dated 2017-03-09.

## Findings

### ACP callbacks are cooperative client capabilities

- ACP v1 defines client-provided `fs/read_text_file` and `fs/write_text_file`. An agent must not call a method unless the client advertises the matching capability. The methods let the client check access and track writes. The client performs the operation and remains responsible for authorization; an agent permission request does not replace the client checks. (context/refs/web/research/20261201-080311-acp-filesystem-isolation/file-system-agent-client-protocol.md; context/refs/web/research/20261201-080311-acp-filesystem-isolation/tool-calls-agent-client-protocol.md)
- `session/request_permission` is optional and its subject is a tool-call update. It is an approval signal, not a filesystem sandbox or a mandatory interception point for every read/write. (context/refs/web/research/20261201-080311-acp-filesystem-isolation/tool-calls-agent-client-protocol.md)
- ACP v2 removes the client filesystem and terminal methods. The migration guide says these methods were inconsistently implemented and directs clients that provide file access to expose tools through MCP. The installed Go SDK `github.com/coder/acp-go-sdk v0.20.0` advertises protocol version 1, so the current connector is an ACP v1 client. (context/refs/web/research/20261201-080311-acp-filesystem-isolation/migrating-from-v1-agent-client-protocol.md; local module `constants_gen.go`)

### OpenCode permissions can reduce tool access, not confine the process

- OpenCode ACP speaks protocol v1, supports provider/model selection and accepts MCP servers on a session. Its published initialize capabilities do not advertise client filesystem access. The real `opencode/big-pickle` probe read `README.md` from the temporary workspace without a bridge read callback; bridge audit showed only snapshot materialization. (context/refs/web/research/20261201-080311-acp-filesystem-isolation/acp-opencode.md; prior integration result recorded in the active plan)
- OpenCode permissions allow all actions by default, including external-directory access. Its docs warn that shell tools have the host user’s filesystem, process and network authority, and shell path analysis is best-effort. A per-project `ask` rule is therefore not a process boundary. (context/refs/web/research/20261201-080311-acp-filesystem-isolation/permissions-opencode.md)
- OpenCode `tool.use` policies can hard-deny tool actions after normal permission rules and saved approvals. Managed system configuration has the highest precedence; project config alone is weaker because config is merged by scope and user/system configuration can affect the result. (context/refs/web/research/20261201-080311-acp-filesystem-isolation/policies-opencode.md; context/refs/web/research/20261201-080311-acp-filesystem-isolation/config-opencode.md)
- OpenCode can receive MCP servers over ACP. A local bridge-owned MCP server exposing only Workspace-backed read/write tools is a possible operation-level audit path for OpenCode and aligns with ACP v2’s client-tool direction. This is an architectural inference from the protocol/config docs; the repository has not implemented or tested this route. (context/refs/web/research/20261201-080311-acp-filesystem-isolation/acp-opencode.md; context/refs/web/research/20261201-080311-acp-filesystem-isolation/migrating-from-v1-agent-client-protocol.md)

### Process sandbox options depend on host OS

- macOS `sandbox-exec` exists on this host, but its local manual marks it `DEPRECATED`; it is unsuitable as a durable production dependency. Apple’s App Sandbox is entitlement/code-signing based and supports sandbox inheritance for child targets, but packaging an existing Go service plus a separately installed OpenCode CLI as a signed sandboxed app is a larger integration, not a drop-in command wrapper. (local `man sandbox-exec`; context/refs/web/research/20261201-080311-acp-filesystem-isolation/enabling-app-sandbox.md)
- Linux Landlock can restrict filesystem access for a process and future children without a privileged setup; newer ABI versions add network port restrictions. Availability and ABI must be detected at runtime, and policy must fail closed if the required rights are unavailable. A launcher helper is needed to install restrictions before executing OpenCode; applying the rules only to the Go bridge process would also restrict the bridge itself. (context/refs/web/research/20261201-080311-acp-filesystem-isolation/landlock-unprivileged-access-control-the-linux-kernel-documentation.md)
- Bubblewrap constructs a mount namespace from explicit binds, but its own README says it is a low-level building block, not a ready-made sandbox: the caller’s mount and namespace arguments define the security policy. A rootless configuration can expose system/runtime files read-only, one workspace read-write, and a private writable temp/home. Its user-namespace availability is a deployment prerequisite. (context/refs/web/research/20261201-080311-acp-filesystem-isolation/bubblewrap-readme-md-at-main-containers-bubblewrap-github.md)
- Docker seccomp constrains system calls and its default profile is described as moderately protective. Seccomp alone does not determine which host files are visible; filesystem confinement needs container mounts/root filesystem and capability controls as well. A container can keep outbound provider access, so egress still needs a proxy/firewall policy if only approved endpoints should be reachable. (context/refs/web/research/20261201-080311-acp-filesystem-isolation/seccomp-security-profiles-for-docker-docker-docs.md)

## Evidence

The complete captured source set is under `context/refs/web/research/20261201-080311-acp-filesystem-isolation/`. The captured current Apple documentation pages returned metadata but no article body, so findings about App Sandbox packaging rely only on the captured Apple archive and are deliberately limited. ACP v1 and v2 findings come from separate versioned protocol references. OpenCode behavior also has one runtime probe in the active plan, so its bypass finding is observed rather than inferred from documentation alone.

## Limits and open points

- No OS sandbox was implemented or tested in this run.
- The OpenCode `tool.use` managed-policy approach has not been tested against the installed v2.4.2 binary or injected user/project configuration.
- The local MCP-server approach has not been implemented; OpenCode would need built-in `read`, `edit`, `glob`, `grep`, shell, subagents, and unrelated MCP/plugin routes disabled by an authoritative policy, then tested with allowed and denied file operations.
- There is no selected production deployment OS/runtime. The local host is macOS; a deployment may be Linux.
- Allowing model-provider network traffic through a process sandbox leaves outbound exfiltration possible unless the network is separately constrained.

## Feeds

- Follow-up analysis: compare the layered OpenCode/MCP route, an ACP v1 callback-only adapter, and OS-level isolation for this project.
- Open user choice: the production ACP adapter and isolation boundary; see `context/questions/20261201-081623-acp-adapter-selection-and-sandbox-contract.md`.
