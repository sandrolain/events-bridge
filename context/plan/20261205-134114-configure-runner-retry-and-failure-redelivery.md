---
kind: plan
uid: 01a24639-11d5-7fdf-9236-6e8fff05904a
summary: Add generic runner configuration for bounded local retries and per-runner failure disposition, with bridge-owned source settlement.
context: User-approved implementation of runner-scoped retries and redelivery policy.
objective: pipeline-delivery-and-operations
status: completed
created: 2026-12-05T12:41:14Z
updated: 2026-12-05T13:11:52Z
project: events-bridge
links:
  - analysis/20261204-115955-scoped-event-retry-and-failure-destination.md

sources:
  - analysis/20261204-115955-scoped-event-retry-and-failure-destination.md

analysis_id: 01a240b5-f1f3-7c5a-9512-50e6f3d1e91e
---
## Objective

Add generic, per-runner controls for bounded retries and failure disposition. A runner may opt into retrying its own `Process` call and may choose whether an exhausted/failed call requests source redelivery or lets the next stage proceed. The bridge remains the sole owner of ACK/NAK.

## Constraints and assumptions

- Preserve current behavior by default: one Process call and redelivery (NAK) on failure.
- Retry is opt-in; configuring it asserts that repeating the runner operation is safe for that deployment.
- `maxAttempts` counts total calls, including the first.
- `onError: continue` records a failed runner and moves to the next configured stage; the pipeline may ACK only after subsequent stages complete.
- Cancellation stops retry waits and follows existing unsettled cancellation behavior.
- Do not retry workspace preparation, expression evaluation, settlement, or connector shutdown errors.

## Out of scope

Failure destinations, durable queues, global pipeline replay, exactly-once behavior, automatic error classification, source-specific redelivery tuning, and changes to runner plugin option schemas.

## Design contract

Extend generic `connectors.RunnerConfig` with a validated retry policy (bounded total attempts, initial/max delay) and failure disposition. Keep all orchestration in bridge; invoke the same runner instance with the same message and context on each attempt. Use standard-library timers and jitter; add no dependency. Keep legacy configurations equivalent to maxAttempts=1 and onError=redeliver. Document the YAML shape and the safety implications.

## Phases

### Phase 1 — Generic config and bridge behavior
- [x] P1 Add generic retry and onError fields with validation/default semantics. <!-- c1 -->
- [x] P2 Retry Process calls with bounded, cancellation-aware jittered backoff. <!-- c2 -->
- [x] P3 Apply runner onError disposition after Process failure and preserve outcome/settlement metrics. <!-- c3 -->

### Phase 2 — Documentation
- [x] P4 Document generic runner options, defaults, example YAML, and retry safety. <!-- c4 -->

### Validation
- [x] V1 Add behavior-focused tests for defaults, retries, exhaustion, continue/redelivery, and cancellation. <!-- c5 -->
- [x] V2 Run affected package tests, build, lint, SDT reindex/lint and agent gate; record evidence and remaining limits. <!-- c6 -->

## Verification

Run `go test ./src/connectors ./src/config ./src/bridge`, `task build`, and `task lint`. Run the project hard gate with `sdt agent gate` when its configured tools are available. Validate configuration examples through existing config tests.

## Completion criteria

- Generic retry and disposition decode from YAML and preserve defaults for existing configurations.
- Retry calls are bounded and cancel promptly.
- Exhausted failures either NAK or proceed according to that runner's explicit policy.
- Tests and required gates report results without claiming unsupported source durability.
- README documents configuration and warns that retry requires safe/idempotent operations.

## Review

Verify-step protocol: each finding ends as **CONFIRMED**, **DISPROVED**,
**UNVERIFIED** or **DISCREPANT**, with evidence (command output, file path).
An independent pass validates findings; the author of the phase does not self-approve.

### Findings

- [ ] Generic RunnerConfig retry and onError policies decode and validate; focused config tests passed. — CONFIRMED <!-- c7 -->
- [ ] Retry exhaustion, retry success, continue, default NAK, and cancellation behavior passed focused bridge tests. — CONFIRMED <!-- c8 -->
- [ ] The complete bridge package suite is green. — UNVERIFIED <!-- c9 -->
- [ ] Fresh full package tests for connectors, config, and bridge pass with localhost access enabled. — CONFIRMED <!-- c10 -->
- [ ] The fresh recorded delivery gate passes lint, gosec, and govulncheck. — CONFIRMED <!-- c11 -->
- [ ] The complete bridge package suite is green. — CONFIRMED <!-- c12 -->

### Gate

2026-12-05T12:50:11Z (sdt agent gate) — FAILED at step govulncheck
Schema: 1; revision: f272e22a59f27ace3a6bc7994e762d237dd600a0; dirty: true; config SHA-256: a6a685a458ae4c12496f1f0f8767153e8fdab3d5ab2f1decd713adfec34b808e
- lint: passed (16.32s)
  Reason: command exited successfully
- gosec: passed (17.99s)
  Reason: command exited successfully
- govulncheck: failed (5.75s)
  Reason: exit status 1

2026-12-05T13:09:40Z (sdt agent gate) — passed
Schema: 1; revision: f272e22a59f27ace3a6bc7994e762d237dd600a0; dirty: true; config SHA-256: a6a685a458ae4c12496f1f0f8767153e8fdab3d5ab2f1decd713adfec34b808e
- lint: passed (48.08s)
  Reason: command exited successfully
- gosec: passed (25.18s)
  Reason: command exited successfully
- govulncheck: passed (5.76s)
  Reason: command exited successfully
