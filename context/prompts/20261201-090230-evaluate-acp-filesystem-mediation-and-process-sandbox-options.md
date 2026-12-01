---
kind: prompt
uid: 01a230a0-712c-7ee9-a609-6069584cbdad
title: Evaluate ACP filesystem mediation and process sandbox options
summary: Collect primary-source evidence on ACP client filesystem callbacks, OpenCode permission controls, and OS-level sandbox choices for safely handling agent file access.
status: active
created: 2026-12-01T08:02:30Z
updated: 2026-12-01T08:13:21Z
project: events-bridge
links:
  - questions/20261201-081623-acp-adapter-selection-and-sandbox-contract.md

sources:
  - questions/20261201-081623-acp-adapter-selection-and-sandbox-contract.md
results:
  - research/20261201-090828-acp-filesystem-mediation-and-process-sandbox-options
derived_from: analysis/20261201-061953-workspace-propagation-and-agent-integration.md
---
## Research request

Compare two controls for the Events Bridge ACP runner: (1) mediated file operations through ACP client callbacks and (2) OS-level confinement of the adapter process. Establish ACP v1 versus v2 filesystem behavior; OpenCode ACP permission/policy controls and config precedence; whether ACP permission requests can mediate internal file tools; and viable process sandbox choices for macOS and Linux. Focus on an adapter that needs model-provider network access while only the attempt workspace is writable. Report security boundaries, compatibility constraints, operational costs and testable acceptance criteria. Separate facts from inference; do not make a product decision.

## Primary-source URLs

- [ACP v1 file system](https://agentclientprotocol.com/protocol/v1/file-system)
- [ACP v1 tool calls and permission requests](https://agentclientprotocol.com/protocol/v1/tool-calls)
- [ACP v1 overview](https://agentclientprotocol.com/protocol/v1/overview)
- [ACP v2 migration](https://agentclientprotocol.com/protocol/v2/migration)
- [OpenCode ACP](https://opencode.ai/docs/cli/acp/)
- [OpenCode permissions](https://opencode.ai/docs/permissions/)
- [OpenCode policies](https://opencode.ai/docs/policies/)
- [OpenCode configuration](https://opencode.ai/docs/config/)
- [Apple App Sandbox](https://developer.apple.com/documentation/security/app-sandbox)
- [Apple App Sandbox file access](https://developer.apple.com/documentation/security/accessing-files-from-the-macos-app-sandbox)
- [Linux Landlock](https://docs.kernel.org/userspace-api/landlock.html)
- [Docker seccomp](https://docs.docker.com/engine/security/seccomp/)
- [Bubblewrap](https://github.com/containers/bubblewrap/blob/main/README.md)
## Runs

| Date/time | Tool | Scope | Status | Result |
|---|---|---|---|---|
| 2026-12-01 10:03 Europe/Rome | `sdt research` / crawldown | ACP v1/v2, OpenCode ACP permissions/config, Apple App Sandbox, Linux Landlock, Docker seccomp and Bubblewrap; 14 captured URLs, no paid search | verified | `research/20261201-090828-acp-filesystem-mediation-and-process-sandbox-options.md` |
