---
kind: plan
uid: 01a228b9-2382-70dd-a164-a3ea077bb2e2
summary: Bound managed gRPC plugin status checks by lifecycle and timeout, report unhealthy periodic status without stopping the service, and document the contract.
context: User selected plugin liveness after reviewing the architecture candidates and approved the monitoring-only failure policy.
objective: plugin-liveness
status: active
created: 2026-11-29T19:12:31Z
updated: 2026-11-29T19:33:26Z
project: events-bridge
links:
  - analysis/20261129-200929-plugin-liveness-checks.md

sources:
  - analysis/20261129-200929-plugin-liveness-checks.md
depends_on: []

analysis_id: 01a228b6-5bd6-7c5a-97dc-514e9dce94ac
---

## Objective
Implement bounded status observation for managed gRPC plugins, report periodic failures without stopping or restarting the service, and document the existing timing defaults. This independent plan covers analysis objectives O1–O3; there are no sibling waves.

## Constraints and assumptions
- Preserve startup status retries and the `STATUS_READY` gate.
- Periodic RPC failures, nil responses, and statuses other than `STATUS_READY` are logged; polling and the service continue, with no automatic stop or restart.
- Use the existing effective plugin timeout and status interval; defaults remain 5 seconds and 3 seconds, respectively.
- Use the plugin lifecycle context so `Stop` cancels in-flight status calls. A timeout only bounds the host RPC wait; it cannot promise cancellation of work internal to a plugin handler.
- Keep periodic checks serialized; a slow call may delay the next check.
- The user authorized test-only expansion on 2026-11-29 to reach at least 80% package coverage; do not broaden production behavior.

## Out of scope
- Automatic restart or process termination, alerting, metrics, a health endpoint, protocol changes, source settlement changes, and in-process Go `.so` connectors.
- Changing retry policy, timing defaults, or plugin configuration fields.

## Design contract (style, architecture, dependencies)
- Extend the existing plugin-manager status-check path; do not add a parallel monitor or dependencies.
- Pass the lifecycle context into `checkStatus` and layer `Plugin.timeout` with `context.WithTimeout` for each RPC.
- Treat a nil response as an explicit error. Startup still requires `STATUS_READY`; periodic checks log RPC errors and all non-READY states with plugin name, status, and optional plugin error, then return to polling.
- Reject non-positive `StatusInterval` before `time.NewTicker`; keep the current default and config shape.
- Follow existing Go test and structured logging patterns; update the README's managed-plugin description.

## Phase 1 — Characterize the contract in tests
**Goal:** Add regression tests for startup gating, periodic failure reporting and continuation, and bounded lifecycle-aware status calls.
**Depends on:** None.
**Analysis objectives:** O1, O2.
**Approach:** Extend the plugin-manager fake status client and existing tests; assert observable calls, cancellation/deadline, logging, and that periodic failures do not stop the plugin.
- [x] Verify startup still retries until `STATUS_READY` and does not start periodic monitoring early. <!-- c1 -->
- [x] Verify a non-READY periodic response (including its optional error) is logged, a later check runs, and the plugin is not stopped or restarted. <!-- c2 -->
- [x] Verify a periodic RPC error is logged and a later check runs without stopping or restarting the plugin. <!-- c3 -->
- [x] Verify status RPCs honor the effective timeout and lifecycle cancellation; nil responses return an explicit error. <!-- c4 -->
- [x] Verify a non-positive interval returns an explicit error instead of panicking. <!-- c5 -->
- [x] Add focused tests for uncovered plugin-manager lifecycle paths until package coverage reaches at least 80%, without changing production behavior. <!-- c24 -->

## Phase 2 — Implement bounded liveness monitoring
**Goal:** Apply the existing timeout and lifecycle context to status checks and report unhealthy periodic states without changing service state.
**Depends on:** Phase 1.
**Analysis objectives:** O1, O2.
**Approach:** Reuse the status helper for startup and periodic calls; validate the ticker interval before starting the monitor; keep the loop serial and preserve startup gating.
- [x] Use a lifecycle-derived, timeout-bounded context for startup and periodic status RPCs, with explicit nil-response handling. <!-- c6 -->
- [x] Log RPC errors and non-READY periodic states with plugin and status details, then continue polling without stop/restart behavior. <!-- c7 -->
- [x] Reject invalid intervals before ticker creation while preserving the configured default. <!-- c8 -->

## Phase 3 — Document plugin liveness
**Goal:** Make the managed plugin startup and periodic liveness contract clear to README readers.
**Depends on:** Phase 2.
**Analysis objectives:** O3.
**Approach:** Update the existing plugin architecture section with startup readiness, periodic logging/continuation policy, and the current interval/timeout defaults. No dedicated `context/architecture` page exists; README is the described user-facing surface.
- [x] Update README with the startup gate, periodic status handling, and timing defaults without implying automatic recovery. <!-- c9 -->

## Phase 4 — Validation
**Goal:** Verify the changed plugin-manager paths, consumer build, repository checks, and context records.
**Depends on:** Phases 1–3.
**Analysis objectives:** O1, O2, O3.
**Approach:** Enumerate the affected cells: plugin-manager startup/status paths; plugin subtree tests and race tests; README managed-plugin description; repository lint/check gate; SDT analysis/plan index and lint. Record package coverage and any existing baseline failures precisely.
- [x] Run the complete affected plugin package suite with coverage; manager-package coverage is 88.7%, above 80%, after user-authorized test-only expansion. <!-- c10 -->
- [x] Run race-enabled tests for `./src/connectors/plugin/...` and build the project through the declared mise/task workflow. <!-- c11 -->
- [x] Run `golangci-lint run ./src/...` and `mise exec -- task check`; distinguish pre-existing findings from regressions. <!-- c12 -->
- [!] Cold-read the updated README from a fresh context; if no fresh context is available, record the check as deferred and state what remains unverified. (blocked: No fresh reader context was available for the cold-read; defer it and leave README cold discoverability unverified.) <!-- c13 -->
- [!] Reindex and lint SDT context; attempt the required daily change-log update only through supported SDT corpus operations. The existing SDT limitation and prior user direction prohibit substituting a worklog or editing the corpus outside SDT. (blocked: SDT does not support context/changes as a writable corpus type, and prior user direction stopped first-class integration and worklog substitution; do not edit the corpus outside SDT.) <!-- c14 -->
## Completion criteria
- [x] Objectives O1–O3 are verified by tests and README content. <!-- c15 -->
- [x] The affected scope meets the 80% coverage target, or the exact changed-scope evidence and any baseline shortfall are recorded. <!-- c16 -->
- [x] All available repository and SDT validation results are recorded; unresolved gates and the daily change-log blocker remain explicit. <!-- c17 -->

## Review

### Findings

- [ ] Periodic non-READY and RPC error paths are logged, monitoring continues, and no shutdown call is issued. — CONFIRMED <!-- c18 -->
- [ ] Status RPCs use effective timeout deadlines and lifecycle cancellation; nil responses and non-positive intervals fail explicitly. — CONFIRMED <!-- c19 -->
- [ ] Startup retries a STARTUP status until READY and surfaces status RPC failures after configured retries. — CONFIRMED <!-- c20 -->
- [ ] README documents the managed plugin startup gate, periodic policy, timing defaults, and positive interval requirement. — CONFIRMED <!-- c21 -->
- [x] The plugin-manager package reaches the 80% coverage target after test expansion (88.7%). — CONFIRMED <!-- c22 -->
- [ ] A fresh-context cold-read of the README was completed. — UNVERIFIED <!-- c23 -->
### Verify-step

### Evidence (2026-11-29)
- **passed** — `mise exec -- go test -count=1 -timeout=60s -coverprofile=./tmp/plugin-manager.cover ./src/connectors/plugin/manager`: manager package coverage 88.7%, above the 80% target. The user authorized test-only coverage expansion after the initial 72.5% result.
- **passed** — `mise exec -- go test -race -count=1 -timeout=90s ./src/connectors/plugin/...`; no races. The race run exposed concurrent access to `Plugin.stopped` between the monitor and `Stop`; changing the flag to `atomic.Bool` resolved it.
- **passed** — `mise exec -- task build`.
- **passed** — `mise exec -- golangci-lint run ./src/...`: 0 issues.
- **not passed** — `mise exec -- task check` exits 201 at pre-existing Hadolint `docker/Dockerfile:76 DL3025` (`DL3066` at line 67 is informational). Formatting, lint, and the full `./src/...` test tasks completed; the manager package reported 88.4% in this gate. Trivy emitted vulnerability/misconfiguration/secret-scan findings, and the license task emitted unknown license-type warnings but continued.
- **passed** — README search found the liveness section and startup/periodic policy. **UNVERIFIED** — cold-reader clarity; no fresh reader context was available.
- **completed with warnings** — `sdt context reindex` skipped unchanged `context/index.md` and left `context/index.json` unchanged. `sdt context lint` reported 0 critical issues and 2 warnings that this plan and the runner-environment-overrides plan are derivably complete and suggest `sdt context sync`. Do not sync this plan: its cold-read and daily change-log blockers remain unresolved.
- **UNVERIFIED** — daily change-log entry; SDT does not support `context/changes` as a writable corpus target, and prior user direction rejects a worklog substitute.
### Gate

2026-11-29T19:22:29Z (sdt agent gate) — excluded
Schema: 1; revision: c29dec6c367530537340a34a166e0f8f070f1dc6; dirty: true; config SHA-256: d5eef86de366041891b03cabdd0e400478ef99549e5d7f0929a696eda6774adc
