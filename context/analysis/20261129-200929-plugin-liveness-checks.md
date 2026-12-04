---
kind: analysis
uid: 01a228b6-5bd6-7c5a-97dc-514e9dce94ac
title: Plugin liveness checks
summary: Defines periodic status monitoring for managed gRPC plugin processes while preserving startup readiness gating and continuing after periodic failures.
context: The user selected plugin liveness from the deferred utility and architecture candidates; the manager already polls status but ignores non-READY responses and uses unbounded status calls.
objective: plugin-liveness
categories:
  - improvement
status: active
created: 2026-11-29T19:09:29Z
updated: 2026-11-29T19:26:00Z
project: events-bridge
links:
  - analysis/20261127-065315-event-service-utility-and-architecture.md

sources:
  - analysis/20261127-065315-event-service-utility-and-architecture.md
plans_ids:
  - 01a228b9-2382-70dd-a164-a3ea077bb2e2
---

## Problem statement
The plugin manager already checks the gRPC `Status` RPC during startup and periodically after the plugin becomes ready. Periodic RPC failures are logged, but non-READY responses are only debug-logged and followed by a TODO; status calls use `context.Background()` without a deadline or lifecycle cancellation. The user selected plugin liveness and confirmed the runtime policy: retain startup retries and READY gating; during periodic checks log RPC errors and non-READY status, continue operating, and do not stop or restart the service.

## Current state
- Scope is the managed external gRPC plugin process in `src/connectors/plugin/manager`, not the in-process Go `.so` plugin loader.
- `PluginConfig.StatusInterval` defaults to 3 seconds and `Timeout` defaults to 5 seconds. `PluginManager.CreatePlugin` stores an effective timeout in `Plugin.timeout`, using `DefaultTimeout` when the configured timeout is non-positive.
- `Plugin.Start` initializes a plugin lifecycle context, starts the process, and calls `connect`. `connect` retries status checks using configured retry/delay and requires `STATUS_READY`; only after success does it launch `startCheckStatus`.
- The periodic loop uses a single ticker and goroutine. It logs RPC errors, debug-logs successful statuses, and currently ignores non-READY status with a TODO. It does not currently stop or restart the process.
- `checkStatus` calls `Status` with `context.Background()` and no timeout, so a stalled RPC can block both startup retry and periodic monitoring, and cannot be canceled by `Plugin.Stop`.
- The protocol already defines `STATUS_STARTUP`, `STATUS_READY`, `STATUS_ERROR`, and `STATUS_SHUTDOWN`; `StatusRes` includes an optional error string. The bootstrap exposes this status and marks setup failures as `STATUS_ERROR`.
- `time.NewTicker` panics for a non-positive interval. The config field currently uses `validate:"omitempty"`, so an explicit zero interval is not rejected by that field's validator tag.
- The plugin manager tests provide a fake `Status` client but contain no tests for periodic status behavior. The README documents plugin architecture and gRPC source settlement but not the managed plugin liveness policy or its timing settings.

## Constraints
- Preserve the previously accepted startup retry and `STATUS_READY` gate.
- A periodic RPC error or any status other than `STATUS_READY` must be logged; monitoring and the service continue, without automatic stop or restart.
- Use existing `StatusInterval` and effective plugin `Timeout` settings; add no protocol field or dependency.
- Keep source settlement, message retries, plugin shutdown policy, and in-process Go plugin loading unchanged.
- On 2026-11-29, the user explicitly authorized expanding tests in the plugin-manager package to reach the 80% coverage target; this permits test-only coverage work, not additional production behavior.

## Assumptions & Unknowns
- High confidence: liveness means periodic observation/reporting of the plugin's existing `Status` contract, not a guarantee that every operation succeeds.
- High confidence: using the existing effective plugin timeout for each status RPC is appropriate; without it the monitor can hang indefinitely, and no new timeout setting is needed.
- A successful status response is healthy only when its enum is exactly `STATUS_READY`; all other defined or future values are treated as non-READY.
- A response with a plugin-provided error string should include that detail in the host log, while preserving the status enum as a structured field.

## Non-goals
- Add automatic plugin restart, process termination, startup failover, alerting, metrics, or a new health endpoint.
- Change the gRPC protocol, status enum, source ACK/NAK behavior, or external plugin startup contract.
- Apply this behavior to Go shared-object connectors loaded by `src/utils/goplugin.go`.

## Behaviour decisions
- Startup continues to retry status RPCs and does not connect until `STATUS_READY`, as already implemented. Example: a plugin reporting `STATUS_STARTUP` at startup remains subject to existing retries.
- After startup, each periodic RPC error or non-READY result is logged and the next interval is still checked; the host does not stop or restart the plugin. Example: `STATUS_ERROR` with a plugin error string produces a log entry, but the service stays running.
- Decider: user direction recorded in the [utility and architecture analysis](20261127-065315-event-service-utility-and-architecture.md#L81-L84) and reaffirmed by the current request.

## Design decisions
- Derive each `Status` RPC deadline from the plugin lifecycle context and `Plugin.timeout`, which already contains the configured timeout or the manager's default. Startup retries and periodic polling share this bounded helper; stopping the plugin cancels an in-flight check.
- Keep a single serialized polling loop. Log RPC failures and non-READY results at error level with plugin name, status, and optional plugin error; do not mutate process state or restart.
- Reject a non-positive `StatusInterval` before creating the ticker, returning an explicit error rather than risking a ticker panic. Keep the existing 3-second default.
- Treat a nil status response with no RPC error as an explicit status-check error so neither startup nor periodic paths can panic.

## Prior art
- [Utility and architecture analysis](20261127-065315-event-service-utility-and-architecture.md) — records the deferred liveness candidate and the accepted periodic failure policy.
- [Plugin ACK/NAK analysis](20261127-165240-plugin-source-ack-nak-propagation.md) and [implementation plan](../plan/20261127-171228-plugin-source-ack-nak-propagation.md) — use the existing plugin timeout for gRPC operations; settlement behavior is out of scope here.
- [Runner cancellation plan](../plan/20261129-110221-runner-cancellation-propagation.md) — establishes deriving operation deadlines from the owning lifecycle context.

## Objectives
- [ ] O1 Periodic status errors and non-READY responses are logged and monitoring continues without stopping or restarting the plugin; startup retry/READY gating remains unchanged. <!-- c1 -->
- [ ] O2 Status RPCs are bounded by the effective plugin timeout and canceled with plugin lifecycle shutdown; invalid intervals and nil status responses fail explicitly rather than panic. <!-- c2 -->
- [ ] O3 README documents the managed gRPC plugin liveness behavior and existing interval/timeout defaults. <!-- c3 -->

## Evidence / sources
- [Plugin manager](../../src/connectors/plugin/manager/plugin.go#L20-L30) defines the interval/timeout defaults; `Start`, `connect`, `startCheckStatus`, and `checkStatus` implement startup and polling at lines 152-270.
- [Plugin manager tests](../../src/connectors/plugin/manager/plugin_test.go) provide a fake status client but no periodic liveness cases.
- [Plugin protocol](../../src/connectors/plugin/proto/plugin.proto#L11-L44) defines status values and the optional error; [bootstrap](../../src/connectors/plugin/bootstrap/bootstrap.go#L115-L140) manages status transitions.
- [README plugin architecture](../../README.md#L108-L125) describes plugin loading and gRPC settlement but not liveness timing or runtime handling.
- [Config parsing](../../src/utils/goplugin.go#L69-L100) applies defaults, decodes plugin options, and validates the resulting config.

## Risks and unknowns
- `StatusInterval` (3 seconds by default) is shorter than `Timeout` (5 seconds). The existing serialized loop avoids overlapping RPCs, but checks can occur less frequently than the interval when a call is slow; do not introduce concurrency or promise exact cadence.
- Logging every failed interval can be noisy during prolonged plugin failure. Rate limiting is not included because the accepted behavior is to log periodic failures and continue.
- Context deadlines make the host stop waiting, but cannot guarantee that plugin-side work already started by a custom `Status` handler is itself canceled.
