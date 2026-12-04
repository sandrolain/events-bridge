---
kind: plan
uid: 01a227cb-4cf9-7c31-9fde-2f33b994eb0f
summary: Implements NATS request mode as an inbound responder using the original Reply subject, one-way handling, generic failure replies, and no unused request timeout.
context: Implementation of the user-selected NATS request-mode inbound responder contract.
objective: source-settlement-hardening
status: completed
created: 2026-11-29T14:52:44Z
updated: 2026-11-29T15:04:28Z
project: events-bridge
links:
  - analysis/20261128-133356-nats-request-mode-reply-contract.md

sources:
  - analysis/20261128-133356-nats-request-mode-reply-contract.md
rigor: P3

analysis_id: 01a22225-dce8-7072-b440-6f98529f8e6a
---
## Objective

Repair NATS source `mode: request` as an inbound responder. Deliver successful runner output to the original requester's NATS `Reply` subject only when `source.reply` is enabled, process messages without a `Reply` subject as one-way, return a generic JSON error on processing failure, and remove the ineffective request timeout. The response is application-level; it does not promise broker ACK/NAK, durability, or redelivery.

## Constraints and assumptions

- Follow the user's selected contract recorded in the source analysis and resolved question.
- Request mode remains a core NATS `Subscribe` or `QueueSubscribe` handler on the configured subject; it does not become an outbound requester or JetStream consumer.
- A successful response contains the final payload only, and is sent only when `source.reply` is enabled and the incoming message has a `Reply` subject.
- A runner processing failure returns exactly `{"error":"request processing failed"}` when the incoming message has a `Reply` subject. Do not expose internal error details.
- A message without `Reply` is valid one-way input; ACK/NAK operations must not attempt a response.
- In request mode, ACK, NAK, and Reply capabilities describe the application-level success/error response operations. They do not imply broker-level settlement or redelivery. Other NATS modes retain their existing capability semantics.
- Preserve payload-only NATS responses; do not add response metadata or headers.
- Remove `RequestTimeout`; the responder does not wait for a response. Callers control their own request timeout.
- No new dependencies are needed. Use the existing embedded NATS server helper for runtime request/reply tests.
## Out of scope

- Outbound NATS requests, JetStream settlement changes, retries, redelivery, or durable delivery guarantees.
- NATS response headers or metadata transport.
- Behavior changes to Core NATS subscribe, JetStream subscribe, or KV-watch modes except for shared code that must preserve their current behavior.
- Changes to runner APIs, external connectors, or unrelated coverage and pre-existing repository findings.

## Design contract (style, architecture, dependencies)

- Correct `SourceConfig.Mode` documentation to describe an inbound responder and remove the unused `RequestTimeout` field.
- Mark request-mode messages explicitly in `NATSMessage`; remove the temporary inbox, reply channel, and connection/timeout state that existed only for that path.
- For a request-mode ACK, call `msg.Respond(data.Data)` only when reply data and the original `msg.Reply` subject exist. A nil reply payload or missing `Reply` is a no-op; do not invoke broker ACK for Core NATS.
- For a request-mode NAK, respond to the original `msg.Reply` with the exact generic JSON error. With no `Reply`, remain one-way and do not send a response.
- Report request-mode ACK/NAK/Reply as supported application-level operations; retain `Ack:true, Nak:true` for JetStream subscribe and false values for Core subscribe and KV-watch. Bind the mode matrix in the capability test.
- Leave the normal NATS message settlement path and payload-only reply behavior unchanged. Follow existing package patterns and do not add dependencies.
## Phases

### Phase 1 — Implement original-subject responder semantics

**Goal:** Request-mode source messages use the original NATS reply subject for application responses and no longer create an ephemeral inbox.

**Depends on:** None.

**Analysis objectives:** O1 and O2.

**Approach:** Update the source mode contract and request-specific settlement path, remove the unused timeout and ephemeral inbox lifecycle, and keep regular NATS/JetStream behavior unchanged.

- [x] Correct the `SourceConfig.Mode` comment to describe an inbound responder. <!-- c1 -->
- [x] Remove `RequestTimeout` from the source config and remove request-only inbox, channel, and timeout state. <!-- c2 -->
- [x] Route successful request-mode reply data to the incoming message's original `Reply` subject; keep nil data and absent `Reply` as no-ops. <!-- c3 -->
- [x] Return the generic JSON failure response from request-mode NAK without exposing internal details. <!-- c4 -->
- [x] Report request-mode ACK/NAK/Reply application capabilities while preserving the other NATS mode values. <!-- c5 -->
### Phase 2 — Prove request-mode behavior with NATS tests

**Goal:** Regression tests establish success, disabled-reply, failure, and one-way behavior against a running NATS server.

**Depends on:** Phase 1.

**Analysis objectives:** O1 and O2.

**Approach:** Use the existing embedded NATS server helper in the connector tests; exercise request/reply through a real NATS connection, not a mocked message or temporary inbox.

- [x] Update request-mode config and settlement-capability tests, including the other NATS mode expectations. <!-- c6 -->
- [x] Verify a successful request returns the final runner payload to the original requester `Reply` subject. <!-- c7 -->
- [x] Verify successful processing with `source.reply` disabled sends no success response. <!-- c8 -->
- [x] Verify runner failure returns exactly the generic JSON error and no internal details. <!-- c9 -->
- [x] Verify a message without `Reply` is still processed one-way and produces no response error. <!-- c10 -->

### Phase 3 — Document the responder contract

**Goal:** Connector users can distinguish NATS request mode from outbound requests and broker settlement.

**Depends on:** Phase 1.

**Analysis objectives:** O2 and O3.

**Approach:** Update the README capability table and a concise NATS request-mode note; keep inline source comments consistent with the accepted behavior.

- [x] Separate NATS request-mode capabilities from Core subscribe and KV-watch in the README table. <!-- c11 -->
- [x] Document original-`Reply` success behavior, `source.reply`, one-way messages, generic failure JSON, and the absence of broker redelivery guarantees. <!-- c12 -->

### Phase 4 — Validation

**Goal:** Verify the changed NATS request paths, repository compatibility, public documentation, and context records.

**Depends on:** Phases 1, 2, and 3.

**Analysis objectives:** O1, O2, and O3.

**Approach:** Validate each changed cell: source configuration and dispatch (`natssource.go`); request-mode ACK/NAK (`natsmessage.go`); mode capability and config tests (`nats_test.go`); success, disabled success reply, failure, and one-way messages (`natssource_test.go` with the embedded NATS server); and the README table and contract note. Run the package suite, build, full test/coverage task, source lint, complete project gate, and SDT consistency checks. Report existing unrelated findings separately. The README cold-reader check is deferred unless a fresh independent context is available.

- [x] Run the complete NATS connector package tests, including the embedded-server request/reply cases. <!-- c13 -->
- [x] Run the full test/coverage task and record total and NATS-package coverage against the 80% target. <!-- c14 -->
- [x] Run the project build. <!-- c15 -->
- [x] Run `golangci-lint run ./src/...` and resolve findings caused by this change. <!-- c16 -->
- [x] Run `task check`; record any pre-existing or environment-blocked findings separately. <!-- c17 -->
- [x] Run `sdt context reindex` and `sdt context lint`. <!-- c18 -->
- [!] Perform a cold-reader check of the README NATS contract; if no fresh context is available, mark this cell deferred and the claim unverified. (blocked: No fresh independent reader context is available; README cold-reader clarity remains unverified.) <!-- c19 -->

## Dependency graph

```text
Phase 1 (responder implementation) ──┬──> Phase 2 (NATS regression tests) ──┐
                                      └──> Phase 3 (documentation) ─────────┴──> Phase 4 (Validation)
```

Phase 2 and Phase 3 both depend on Phase 1; Validation depends on all delivered changes.

## Completion criteria

- [x] The bridge's successful request response reaches the original NATS requester only when `source.reply` is enabled; missing `Reply` remains one-way. <!-- c20 -->
- [x] Request-mode failures return the exact generic JSON error without exposing internal details, and the unused timeout is removed. <!-- c21 -->
- [x] Request-mode capabilities and README accurately describe application-level responses without implying broker ACK/NAK or redelivery. <!-- c22 -->
- [x] Test, build, lint, project-gate, and SDT results are recorded; baseline failures and coverage gaps are identified rather than attributed to this change. <!-- c23 -->

## Verification

- `mise exec -- go test ./src/bridge ./src/connectors/nats` — full direct-consumer and NATS connector package suites, including embedded NATS request/reply tests.
- `mise exec -- task test` — full source suite and coverage report.
- `mise exec -- task build` — project build.
- `mise exec -- golangci-lint run ./src/...` — required source lint.
- `mise exec -- task check` — complete project gate.
- `sdt context reindex` and `sdt context lint` — context consistency.
## Review

### Findings

- Embedded-NATS tests confirm final successful output reaches the original requester's `Reply`, disabled success replies are suppressed, runner failures return the exact generic JSON, and messages without `Reply` remain one-way for both ACK and NAK. CONFIRMED
- The bridge's existing `source.reply` dispatch and NATS request-mode capability matrix pass their package tests. CONFIRMED
- Full-suite statement coverage is 58.1% and NATS package coverage is 37.8%, both below the 80% target. The behavior introduced here is covered by targeted request/reply tests; unrelated connector coverage was not expanded. DISPROVED
- A cold-reader review of the README was not available in a fresh independent context; the reader-clarity claim remains unverified. UNVERIFIED
### Gate

- `mise exec -- go test ./src/bridge ./src/connectors/nats` — PASS; both affected/direct-consumer package suites pass, including embedded NATS request/reply cases.
- `mise exec -- task build` — PASS.
- `mise exec -- golangci-lint run ./src/...` — PASS, 0 issues.
- `mise exec -- task check` — FAILS at Hadolint after formatting, lint, full tests, Trivy, and license stages ran. Full tests pass; coverage is 58.1% overall and 37.8% for NATS, below the 80% target. Trivy reports 25 findings for the root `go.mod` (11 HIGH, 14 MEDIUM), additional findings under `tmp/ci`, and one HIGH private-key finding at `bin/private_key.pem`. The license command supplies unsupported SPDX-style values to `--disallowed_types`, so it emits warnings and does not provide a valid forbidden-license check. Hadolint exits non-zero for `docker/Dockerfile:76 DL3025`; `docker/Dockerfile:67 DL3066` is informational. These findings are outside this NATS change.
- `sdt agent gate --record --plan plan/20261129-155244-implement-nats-request-responder-contract.md` — the project has no `gate:` declaration in `.sdt.yaml`; SDT recorded the run as excluded. The command results are recorded here.
- `sdt context reindex` — PASS; refreshed `context/index.md` and `context/index.json`.
- `sdt context lint` — PASS, 0 findings.

> Closed with `--allow-unfinished` (2026-11-29): Implementation and automated checks are complete; the README cold-reader cell remains blocked because no fresh independent context was available.

> Closed with `--allow-unfinished` (2026-11-29): Implementation and automated checks are complete; the README cold-reader cell remains blocked because no fresh independent context was available.
