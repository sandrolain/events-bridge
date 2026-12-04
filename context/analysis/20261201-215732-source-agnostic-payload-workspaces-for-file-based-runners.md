---
kind: analysis
uid: 01a23366-01c1-70b4-966e-48053734dea3
title: Source-agnostic payload workspaces for file-based runners
summary: Define and implement payload-first virtual workspaces for file-based runners across event sources, with optional Git snapshots.
context: The existing ACP and ADK implementation only attaches workspaces after resolving Git repository and commit metadata; runners must also process arbitrary source events through virtual event data without requiring Git context.
objective: generic-event-payload-runners
categories:
  - feature-change
status: completed
created: 2026-12-01T20:57:32Z
updated: 2026-12-02T05:33:27Z
links:
  - analysis/20261201-061953-workspace-propagation-and-agent-integration.md
sources:
  - analysis/20261201-061953-workspace-propagation-and-agent-integration.md
project: events-bridge
plans_ids:
  - 01a23369-001a-7010-bb05-3edd7c4957e2
---
## Problem statement

ACP/ADK workspace creation currently requires configured Git repositories plus repository and commit metadata. Source events without Git metadata cannot reach file-based runners, even though the runner input always carries source data. The user requires source-agnostic handling for events from NATS, Kafka, HTTP, gRPC, and other connectors, including events with no payload.

## Current state

- `EventsBridge.ensureWorkspace` rejects missing workspace configuration, repository metadata, or commit metadata before attaching data.
- `RunnerMessage.GetSourceData` reads the immutable source message bytes; `GetData` returns the current pipeline payload.
- `Workspace.NewTemp` already creates an attempt-scoped workspace without a Git baseline; `NewGitSnapshot` creates one with a patch baseline.
- ACP and ADK currently read the original payload through a read-only `event-data://<id>/data` artifact and require a Git patch baseline after agent execution.
- ACP/ADK are the only built-in runners requiring this workspace contract.

## Constraints

- File and payload access stays behind the existing workspace policy and MCP/ADK tools; agents do not receive host filesystem paths.
- Keep optional Git snapshot and patch behavior for events carrying valid Git context.
- Absence of Git metadata is valid. Partial or invalid Git metadata must fail clearly rather than silently discarding context.

## Assumptions & Unknowns

- High confidence: the current pipeline payload (`GetData`) is the bytes the agent can transform; immutable source bytes (`GetSourceData`) remain separately available read-only.
- High confidence: events with no payload can still run; the workspace exposes no payload artifact when source data is absent, while metadata remains available to the agent.
- The output contract preserves the existing agent-response-as-data behavior when the agent does not write the payload. On a payload write, transformed bytes become `RunnerInput` data and response text is also stored as `agent.output` metadata.
- No unresolved behavior choice remains; this fallback preserves existing output behavior while enabling explicit payload transformation.
## Non-goals

- Applying Git patches to the source repository.
- Introducing source-specific payload formats or connector APIs.
- Imposing OS-level sandboxing on local ACP processes.

## Investigation

- Read the bridge path and confirmed `ensureWorkspace` requires Git metadata before it reads any event data.
- Read `RunnerMessage` and confirmed source bytes and current pipeline bytes are distinct.
- Read workspace implementations and confirmed temporary workspace creation exists, while patch generation errors without a Git baseline.
- Read ACP/ADK tool surfaces and confirmed payload is currently read-only and represented through an event-scoped URI, not a physical path.

## Behaviour decisions

- An event without Git metadata receives a private temporary virtual workspace, with event metadata and payload tools; it produces no Git patch metadata.
- An event with both repository and commit metadata receives the configured exact-commit Git snapshot plus payload tools and retains patch output.
- A partial Git context, unknown configured repository, or invalid commit remains an error.
- The mutable payload artifact starts with current pipeline data. The original source payload remains separately read-only.
- A write to the mutable payload updates data for later runners and exposes the assistant response as `agent.output` metadata. Without a payload write, the existing response-as-data behavior is preserved and the response is also recorded in metadata.
- No-payload events continue without an event-data artifact. Empty but present payloads remain valid artifacts; the agent can create payload output through its write tool.
## Design decisions

- Reuse `Workspace.NewTemp` for no-Git cases and `NewGitSnapshot` when Git context is complete.
- Give working payload and immutable source payload distinct virtual URI schemes so neither can collide with snapshot files.
- Add binary-safe, bounded payload read/write operations to the existing workspace API and expose them through the existing ACP MCP and ADK tool boundary.
- Generate patch metadata only when the workspace has a Git snapshot baseline.

## Objectives

- [x] O1 Create workspaces for any event source with absent, complete, partial, or invalid Git context according to the behavior decisions. <!-- c1 -->
- [x] O2 Expose a current mutable payload and immutable source payload through virtual tools, preserving binary bytes and size limits. <!-- c2 -->
- [x] O3 Propagate payload writes through RunnerInput, preserve agent response metadata, and keep Git patches limited to snapshot files. <!-- c3 -->
- [x] O4 Verify bridge, workspace, ACP, ADK, and end-to-end behavior and update user documentation. <!-- c4 -->

## Evidence / sources

- `src/bridge/bridge.go`: workspace materialization and Git metadata requirements.
- `src/message/message.go`: distinction between source and pipeline data.
- `src/workspace/workspace.go`, `src/workspace/patch.go`: temporary workspace, payload and patch contracts.
- `src/connectors/acp/mcp.go`, `src/connectors/adk/adkrunner.go`: current file and payload tool surfaces.
- User clarification in this conversation: all event sources, with or without payload; file-based runners must act on the payload instead of source-specific physical files.

## Risks and unknowns

- Local ACP processes still have the host user's OS permissions; virtual URIs constrain the runner tool interface but do not constitute OS sandboxing.
