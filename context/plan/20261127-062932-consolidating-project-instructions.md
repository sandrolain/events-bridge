---
kind: plan
uid: 01a21b7a-f2f7-7fdf-b874-d01a12fa4d5b
summary: Move and refine the Go project guidance into AGENTS.md while keeping one authoritative instruction source.
context: User requested migrating and improving .github/copilot-instructions.md.
status: completed
created: 2026-11-27T05:29:32Z
updated: 2026-11-27T05:32:09Z
sources:
  - instructions/authoring.md
project: events-bridge
---
## Validation
Goal: verify the instruction surface and SDT document state.
Depends on: none.
Approach: confirm the project guidance is accurate, the former Copilot file points to AGENTS.md, and SDT validation passes.
- [x] Verify the migrated instructions and run `sdt context reindex` plus `sdt context lint`. <!-- c1 -->
