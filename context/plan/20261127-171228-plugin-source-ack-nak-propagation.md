---
kind: plan
uid: 01a21dc7-9415-7f4f-b105-122a10d2e4fb
summary: Implement unary plugin source ACK/NAK RPCs with UUID correlation, optional reply data, configured deadlines, and the agreed global ACK-error behavior.
context: The user accepted Option A and limited implementation to the two in-tree plugin servers; external plugin upgrades are a deployment prerequisite.
objective: plugin-message-ack-nak
status: completed
created: 2026-11-27T16:12:28Z
updated: 2026-11-27T19:04:20Z
project: events-bridge
links:
  - analysis/20261127-165240-plugin-source-ack-nak-propagation.md

sources:
  - analysis/20261127-165240-plugin-source-ack-nak-propagation.md

todos:
  - plugin-message-ack-nak

analysis_id: 01a21db5-71c0-786e-8fb6-927b5357f25f
---
## Objective

Implement end-to-end plugin source ACK/NAK propagation with separate unary RPCs correlated by the existing source UUID. ACK includes the processed data and merged metadata only when `Source.Reply` is enabled. A failed final ACK is logged and processing continues without sending a follow-up NAK for any source type.

## Constraints and assumptions

- Implement Option A from the accepted analysis; retain the server-streaming `Source` RPC and do not add automatic settlement retries.
- Apply the resolved plugin timeout as the deadline for each ACK and NAK RPC; surface RPC errors to the existing bridge handling path.
- Repeated same-disposition settlement for a UUID is idempotent; conflicting ACK/NAK disposition for the same UUID returns an error. UUIDs remain stable across redelivery of one logical message.
- A timed-out ACK has an uncertain outcome. Log it and continue without an opposite disposition.
- The bridge's no-follow-up-NAK behavior applies to all source connectors. Processing failures before final ACK continue to NAK as they do today.
- No new third-party dependencies are expected; use the repository's existing protobuf/gRPC toolchain and generation task.
- Known at plan creation: repository-wide lint and `task check` have pre-existing findings. Re-run the gates and distinguish new regressions from that baseline; do not claim a clean pass if failures remain.

## Out of scope

- Updating plugin implementations in external repositories. Their migration is a release prerequisite before deploying the new host protocol.
- Plugin liveness/status polling, startup readiness, restart behavior, runner cancellation, ACK concurrency, and delivery-order changes.
- Connector-specific redelivery guarantees beyond the UUID settlement contract.

## Design contract (style, architecture, dependencies)

- Keep the existing layering: protobuf service contract in `src/connectors/plugin/proto`, RPC forwarding in the plugin manager, source settlement callbacks in the shared bootstrap API, and connector behavior in the plugin servers.
- Add separate unary ACK and NAK methods keyed by source UUID. ACK has a presence-aware optional reply-data field; successful responses are empty, and failures are gRPC errors. Follow existing protobuf and Go naming conventions and regenerate, rather than hand-edit, generated stubs.
- `manager.Message.Ack/Nak` must call the matching RPC with a bounded context using the configured timeout, preserve absent versus present reply data, return errors, and never retry automatically.
- The bootstrap API exposes ACK/NAK callbacks and forwards requests and errors without silently converting failures to success. Both in-tree plugin servers implement the callbacks and the accepted UUID idempotency behavior.
- Change only the final-ACK error branch in the bridge: log the ACK failure and continue without calling NAK. Preserve the existing processing-error NAK path.
- Extend the existing plugin and bridge tests; do not add a new test framework or dependency. Update the plugin-facing README/API documentation to explain settlement callbacks and the breaking migration requirement.

## Phase 1: Protocol and manager propagation

**Goal:** Define the unary wire contract and connect plugin-backed source messages to the RPCs.

**Depends on:** none.

**Analysis objectives:** O1.

**Approach:** Extend `plugin.proto`, regenerate both protobuf and gRPC Go files with `task gen-plugin-proto`, then implement the manager calls and focused manager tests using existing package patterns.

- [x] Add unary ACK/NAK RPCs keyed by the source UUID; ACK carries optional reply data and successful responses carry no result payload. <!-- c2 -->
- [x] Regenerate and retain the generated protobuf and gRPC service files using `task gen-plugin-proto`. <!-- c3 -->
- [x] Implement manager ACK/NAK forwarding with the configured per-call deadline, correct reply-data presence, error propagation, and no retries. <!-- c4 -->
- [x] Add manager tests for UUID correlation, ACK reply data present/absent, NAK forwarding, RPC errors, and deadline enforcement. <!-- c5 -->

## Phase 2: Bootstrap API and in-tree plugin migration

**Goal:** Make the new settlement contract available to plugin implementations and migrate both checked-in plugin servers.

**Depends on:** Phase 1.

**Analysis objectives:** O1.

**Approach:** Extend the shared bootstrap server callbacks, then migrate `src/connectors/plugin/testassets/testplugin.go` and `testers/runners/plugin/plugin.go`. Exercise the contract through the existing plugin connector integration-test path.

- [x] Add bootstrap ACK/NAK callbacks and focused tests proving request dispatch and callback error propagation. <!-- c6 -->
- [x] Migrate both in-tree plugin servers; key dispositions by emitted source UUID, treat repeated same dispositions as idempotent, and reject conflicts. These fixtures do not implement redelivery; UUID stability across real redelivery remains a source-plugin contract to verify before deployment. <!-- c7 -->
- [x] Add connector integration coverage for ACK/NAK delivery, optional reply data, idempotent repeats, conflicting dispositions, and returned failures. <!-- c8 -->
- [x] Update plugin-facing documentation with the new callback contract and state that external plugins must migrate before deployment. <!-- c9 -->

## Phase 3: Global ACK-error handling

**Goal:** Stop issuing a second disposition after an uncertain final ACK while preserving processing-failure NAK behavior.

**Depends on:** none; this core bridge change is independent of the plugin RPC implementation.

**Analysis objectives:** O1.

**Approach:** Change the final-ACK error branch in `src/bridge/bridge.go` to log and continue directly. Keep `HandleError` and its NAK behavior for failures that occur before final ACK.

- [x] Update final-ACK failure handling so all source types log the error and continue without a follow-up NAK. <!-- c10 -->
- [x] Add bridge tests proving an ACK failure does not call NAK and does not prevent processing the next message. <!-- c11 -->
- [x] Retain or add a processing-failure test proving the source is still NAKed before final ACK. <!-- c12 -->

## Phase 4: Validation

**Goal:** Verify every changed protocol, plugin, bridge, documentation, and build surface before delivery.

**Depends on:** Phases 1, 2, and 3.

**Analysis objectives:** O1.

**Validation cells:** (1) `plugin.proto` and generated Go service/client; (2) manager ACK/NAK success, UUID, timeout, error, and optional-reply cases; (3) bootstrap callbacks and both in-tree plugin servers, including idempotent and conflicting dispositions; (4) bridge ACK-error continuation/no-NAK and processing-error/NAK paths; (5) plugin test asset and tester runner builds; (6) plugin README migration guidance and SDT corpus health.

- [x] Build the plugin connector test asset, run race-enabled tests for `./src/connectors/plugin/...` and `./src/bridge/...`, and compile/test `./testers/runners/plugin`. <!-- c13 -->
- [x] Measure coverage of the new settlement paths and confirm each reaches at least 80%; record package-wide percentages as baseline, and remove only the temporary profile created for this check. <!-- c14 -->
- [x] Run `golangci-lint run ./src/...` and record any remaining baseline findings separately from regressions. <!-- c15 -->
- [x] Run `task check`; report its full result and distinguish known pre-existing failures from any new failure. <!-- c16 -->
- [x] Run `sdt context reindex` and `sdt context lint`; verify the analysis and plan remain correctly linked and active. <!-- c17 -->
## Dependency graph

```text
Phase 1 -> Phase 2 -> Phase 4
Phase 3 ------------> Phase 4
```

Phase 3 has no prerequisite from Phases 1 or 2; it may be implemented independently, but this plan does not split work across agents or task files.

## Completion criteria

- [x] The plugin manager forwards ACK and NAK with UUID correlation, the agreed optional reply payload, configured deadlines, surfaced errors, and no automatic retries. <!-- c18 -->
- [x] Both in-tree plugin servers implement the callback contract and same-disposition idempotency; external plugin migration is clearly a deployment prerequisite, not claimed complete here. <!-- c19 -->
- [x] Final ACK failures log and continue without NAK for every source type, while processing failures still NAK. <!-- c20 -->
- [x] New settlement methods and disposition handlers meet at least 80% coverage; targeted tests pass; lint and `task check` results are recorded with baseline failures separated. <!-- c21 -->
- [x] Plugin documentation, generated protobuf code, and SDT context indexing are up to date. <!-- c22 -->
## Todo closure

- [x] Close the todos this work answers: `plugin-message-ack-nak`. <!-- c1 -->
## Review log

- 2026-11-27: The user selected coverage on changed settlement paths rather than unrelated package-wide expansion. Scoped package totals were plugin connector 76.4%, bootstrap 6.7%, manager 61.1%, generated proto 0%, test asset 20.9%, bridge 94.1%, and tester plugin 16.1%; the new ACK/NAK methods, disposition handlers, and bridge `ackSource` measure 100%. `task test` passed; the scoped linter and `task check` reported existing findings outside the changed files.

## Review

Verify-step protocol: each finding ends as **CONFIRMED**, **DISPROVED**,
**UNVERIFIED** or **DISCREPANT**, with evidence (command output, file path).
An independent pass validates findings; the author of the phase does not self-approve.

### Findings

- [ ] Manager ACK/NAK calls correlate with the source UUID, preserve optional ReplyData, use the configured deadline, and surface RPC errors without retry. Focused tests now assert actual deadline cancellation and one call on errors/timeouts. Evidence: go test -race -count=1 ./src/connectors/plugin/... ./src/bridge/... ./testers/runners/plugin; src/connectors/plugin/manager/message.go and manager/plugin_test.go. — CONFIRMED <!-- c23 -->
- [ ] Bootstrap and both in-repository plugin servers dispatch settlement callbacks and enforce same-disposition idempotency/conflict errors. The connector integration test verifies reply presence, data, and metadata end-to-end. Evidence: race-enabled tests passed; src/connectors/plugin/bootstrap/bootstrap.go, src/connectors/plugin/testassets/testplugin.go, src/connectors/plugin/plugin_connector_test.go, and testers/runners/plugin/plugin.go. — CONFIRMED <!-- c24 -->
- [ ] Stable UUID across actual source redelivery remains unverified: the in-repository fixtures emit new logical messages and do not implement redelivery. Keep UUID stability as a source-plugin contract and deployment prerequisite; do not claim redelivery semantics verified by these fixtures. — UNVERIFIED <!-- c25 -->
- [ ] Bridge behavior is confirmed: final ACK failure is logged without a follow-up NAK and processing continues; pre-ACK processing failures still NAK. Evidence: src/bridge/bridge.go, src/bridge/bridge_test.go, and the passing race-enabled suite. — CONFIRMED <!-- c26 -->
- [ ] Fresh race-enabled changed-scope tests and task test passed. The new ACK/NAK methods, disposition handlers, bridge ackSource, and reply verification measure 100%; package-wide totals remain below 80% in some packages as accepted under the user-selected changed-path scope. Evidence: go test -race -count=1 ./src/connectors/plugin/... ./src/bridge/... ./testers/runners/plugin; task test; go tool cover -func. — CONFIRMED <!-- c27 -->
- [ ] The source linter reports 16 findings and task check stops at lint with 19 findings, all outside files changed for this task. The SDT agent gate was recorded as excluded because .sdt.yaml declares no gate. Evidence: golangci-lint run ./src/...; task check; sdt agent gate --record --plan ... . — CONFIRMED <!-- c28 -->

### Gate

2026-11-27T18:54:39Z (sdt agent gate) — excluded
Schema: 1; revision: 9af95148738ccaae29ca2e61047ca65456fa93e3; dirty: true; config SHA-256: d5eef86de366041891b03cabdd0e400478ef99549e5d7f0929a696eda6774adc
