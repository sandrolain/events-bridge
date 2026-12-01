---
kind: questions
uid: 01a2303f-ac08-790a-8a88-6e151ce5a9ae
summary: Decide how each message identifies the configured local repository and exact commit to materialize before an agent runner.
context: Implementing the accepted attempt-scoped workspace and ACP backend.
status: resolved
created: 2026-12-01T06:16:48Z
updated: 2026-12-01T06:24:55Z
project: events-bridge
links:
  - plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md

sources:
  - plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md
---
## Open questions

- [x] Q1: How should a message identify the Git snapshot for workspace materialization? — decision needed by the user; blocks bridge workspace acquisition. <!-- c1 -->

### Q1: Identify the Git snapshot

- **Status**: answered
- **Raised**: 2026-12-01 by Codex
- **Confidence without an answer**: low
- **Blocks**: plan phase 1 workspace ownership and phase 2 ACP execution
- **Context**: The ACP runner requires an attached workspace. The bridge receives message data and metadata but needs a repository resolver contract.
- **Impact if unanswered**: The workspace cannot be populated from a stable repository revision, and the ACP runner remains unavailable in the pipeline.
- **Options**:
  1. Configure repositories in the bridge and take the commit identifier from message metadata.
  2. Take both repository identifier and commit identifier from message metadata, with repository paths still allowlisted in local config.
  3. Start with a per-attempt temporary directory and add Git snapshot materialization later.
- **Answer**: Proceed with option 1: the bridge configuration maps repository IDs to local repositories, and each message supplies a full commit hash in metadata.
- **Answered by / date**: User instructed completion; Codex records the recommended default, 2026-12-01.
