---
kind: plan
uid: 01a23369-001a-7010-bb05-3edd7c4957e2
summary: Extend ACP and ADK workspaces to all source events, expose mutable binary payload through virtual tools, preserve optional Git snapshots, and validate propagation.
objective: generic-event-payload-runners
status: completed
created: 2026-12-01T21:00:49Z
updated: 2026-12-02T05:33:27Z
project: events-bridge
links:
  - analysis/20261201-215732-source-agnostic-payload-workspaces-for-file-based-runners.md

sources:
  - analysis/20261201-215732-source-agnostic-payload-workspaces-for-file-based-runners.md

analysis_id: 01a23366-01c1-70b4-966e-48053734dea3
---
## Objective

Let ACP and ADK process event payloads from any source through virtual tools, regardless of Git metadata. Preserve exact-commit snapshots and patch output when valid Git context is present.

## Constraints and assumptions

- The bridge remains the owner of workspace creation and lifecycle.
- The workspace tool boundary is the only file and payload access given to ACP/ADK; tools exchange virtual URIs and bounded text/base64, never host file paths.
- Missing both Git metadata keys means payload-only workspace. Supplying only one key, an unknown repository, or an invalid commit is an error.
- Working payload is initialized from current pipeline data. Immutable source bytes are separately read-only.
- A modified payload becomes current pipeline data and is visible to later runners. The agent response is placed in `agent.output` when payload is modified; if no payload write occurs, preserve current response-as-data behavior and also record the response metadata.
- No-payload input is valid; the mutable payload can be created through the write tool.
- No new library or configuration dependency is expected.

## Out of scope

- Applying Git patches to source repositories.
- Connector-specific event file adapters.
- OS-level isolation for local ACP processes.
- Reworking tool permission or network sandbox settings.

## Design contract (style, architecture, dependencies)

Extend the existing `workspace.Workspace` with a separate mutable pipeline payload and immutable source payload. Keep both out of snapshot files and Git patches, each behind opaque attempt-scoped URI schemes. Add bounded base64 read/write workspace operations and expose them through existing ACP MCP and ADK function tools. Use `Workspace.NewTemp` when no Git context is supplied and `NewGitSnapshot` when both configured Git keys resolve. Add a `HasSnapshot` capability so ACP and ADK emit patches only for Git-backed workspaces. Preserve the current agent response in RunnerInput when no payload write occurs; when the mutable payload is written, propagate those bytes and store the response under `agent.output`.

## Phases

## Phase 1 — Source-independent workspace creation

**Goal:** Build a workspace for any event message and retain Git snapshots as optional context.  
**Depends on:** none.  
**Covers:** O1, O2.  
**Approach:** Update bridge workspace initialization to distinguish no Git context from partial/invalid Git context, seed source and current pipeline payload separately, and test temporary and snapshot paths. Add bounded payload workspace operations without filesystem materialization.

- [x] Resolve absent, complete, partial, and invalid Git metadata into the correct workspace behavior. <!-- c1 -->
- [x] Seed current pipeline payload and original source payload separately, including nil and empty inputs. <!-- c2 -->
- [x] Add binary-safe payload read/write methods with configured size bounds, virtual URI validation, auditing, and close behavior. <!-- c3 -->
- [x] Test payload-only workspace creation without workspace repository configuration. <!-- c4 -->
- [x] Test preserved Git snapshot behavior and ensure payload bytes never enter the patch. <!-- c5 -->

## Phase 2 — ACP and ADK payload tools and output

**Goal:** Let both runners read and write binary payloads through virtual tool calls and propagate agent results correctly.  
**Depends on:** Phase 1.  
**Covers:** O2, O3.  
**Approach:** Add bounded base64 payload tools to ACP MCP and ADK. Update their instructions, output handling, and patch generation to work without Git snapshots; keep source payload read-only.

- [x] Expose payload read and write tools in ACP and ADK with URI checks and size limits. <!-- c6 -->
- [x] Prompt agents with the payload URI, payload presence, and binary access contract. <!-- c7 -->
- [x] Propagate written payload bytes; retain response text and legacy response-as-data behavior when no write occurs. <!-- c8 -->
- [x] Emit patch and snapshot metadata only when a Git baseline exists. <!-- c9 -->
- [x] Add runner tests for binary writes, unchanged payloads, and payload-only events. <!-- c10 -->

## Phase 3 — Documentation and validation

**Goal:** Document the source-independent event payload contract.  
**Depends on:** Phase 2.  
**Covers:** O4.  
**Approach:** Update README behavior/configuration examples for source independence, optional Git snapshots, binary tools, and output propagation.

- [x] Document event payload access for all sources, no-Git operation, output propagation, URI boundaries, and absent-payload behavior. <!-- c11 -->

## Phase 4 — Validation

**Goal:** Verify the delivered bridge, workspace, ACP, and ADK behavior.  
**Depends on:** Phase 3.  
**Covers:** O4.  
**Approach:** Run the declared affected package suites, ACP local E2E (including payload-only/no-Git), Docker E2E when a Docker daemon is available, project lint/build gates, and context lint/reindex. Record unavailable cells explicitly.

- [x] Run workspace, bridge, ACP, and ADK package tests. <!-- c12 -->
- [x] Run ACP local E2E for snapshot-backed and payload-only events; run Docker E2E when configured. <!-- c13 -->
- [x] Run `task build`, `task lint`, `sdt context reindex --lint`, and `sdt context lint`. <!-- c14 -->
- [x] Record verify-step verdicts and the delivery gate under Review. <!-- c15 -->
## Dependency graph

Phase 1 → Phase 2 → Phase 3 → Phase 4.
## Completion criteria

- Any source event reaches a workspace-requiring runner without needing Git metadata.
- Valid Git metadata still yields the exact configured snapshot and patch.
- Payload bytes are addressable and writable only through bounded opaque virtual tools.
- Payload writes reach subsequent runners; source bytes remain immutable and separate.
- A no-payload event runs successfully and may produce payload output.
- All changed package tests and declared local delivery checks pass, with unavailable integration cells stated explicitly.

## Review

### Findings

- [x] Build e task fmt-check completati; i package test modificati, la suite seriale go test -p 1 ./src/... e gli E2E ACP locali e Docker sono passati. — CONFIRMED <!-- c16 -->
- [x] task check non è passato: task test parallelo ha avuto un timeout transitorio nel test gRPC e il wrapper ha poi riportato un errore di operatore; la suite seriale completa è passata. — CONFIRMED <!-- c17 -->
- [x] La scansione Trivy del task check segnala finding preesistenti in dipendenze/configurazioni e un bin/private_key.pem ignorato e non tracciato; non vengono dichiarati risolti. — CONFIRMED <!-- c18 -->
- [x] sdt agent gate --record non ha trovato una gate dichiarata in .sdt.yaml; il run senza gate è stato registrato. — CONFIRMED <!-- c19 -->

### Gate

2026-12-02T05:31:57Z (sdt agent gate) — excluded
Schema: 1; revision: a2bcd5c7e30b37710eedfdcf67c676a343a0be88; dirty: true; config SHA-256: d5eef86de366041891b03cabdd0e400478ef99549e5d7f0929a696eda6774adc
