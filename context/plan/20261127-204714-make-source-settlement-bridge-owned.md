---
kind: plan
uid: 01a21e8c-344f-7147-9e6c-1e58f4e9e907
summary: Separates the runner input from source settlement and reports source ACK/NAK/reply capability without promising redelivery semantics.
context: Implementation plan for the accepted source-settlement boundary analysis.
objective: source-settlement-hardening
status: completed
created: 2026-11-27T19:47:14Z
updated: 2026-11-27T20:14:23Z
project: events-bridge
links:
  - analysis/20261127-203203-source-runner-settlement-boundaries.md

sources:
  - analysis/20261127-203203-source-runner-settlement-boundaries.md

analysis_id: 01a21e7e-4e56-71b6-b5e4-2704f78c6991
---
## Objective

Enforce the bridge as the sole owner of original-source ACK/NAK by changing the runner input contract, and make each configured source's ACK/NAK/reply capability explicit. Preserve the user's warning-and-continue policy for unsupported operations and make the breaking runner migration clear to plugin authors.

## Constraints and assumptions

- The public `connectors.Runner.Process` signature will change to accept a settlement-free runner input. In-tree runners and external runner plugins must migrate; no compatibility shim is retained.
- Keep `connectors.Source` unchanged. An optional capability-provider interface reports whether the configured source has a meaningful ACK, NAK, or reply implementation; an absent provider means unknown.
- Capability values do not promise persistence, redelivery, exactly-once processing, or broker-level settlement. Preserve connector-specific semantics.
- Known unsupported ACK/NAK and configured unsupported reply produce startup warnings only; do not fail startup or change existing no-op processing behavior.
- Preserve the existing bridge rule: processing failures NAK, and a failed final ACK is logged without a follow-up NAK. Add no automatic retries.
- No new third-party dependencies are needed: the runner input and capability contract are project-specific types and interfaces.
- Update public docs and the approved `AGENTS.md` Project block. No architecture page was found in the repository.

## Out of scope

- Connector-specific redelivery, retry queues, dead-lettering, checkpoints, or broker policy changes.
- Changes to plugin ACK/NAK RPC semantics or external plugin repositories.
- A new Source interface requirement, a compatibility adapter for runners, metrics, and performance benchmarks.
- Dependency updates unrelated to this API contract.

## Design contract (style, architecture, dependencies)

- Add a `message.RunnerInput` wrapper around the pipeline message. It forwards only the data and metadata operations currently needed by runners; it must not embed or expose `RunnerMessage`, settlement methods, or `GetOriginal`. Keep the original `RunnerMessage` in the bridge for final disposition.
- Change `connectors.Runner.Process` to `Process(*message.RunnerInput) error`. Migrate every in-tree runner, runner test, bridge test, and benchmark to this signature. External Go runner plugins must be rebuilt against the new contract.
- Add `connectors.SettlementCapabilities` with separate `Ack`, `Nak`, and `Reply` booleans, plus an optional `SettlementCapabilitiesProvider` implemented by configured built-in source instances. The booleans describe operation support only, not delivery guarantees.
- At source initialization, log a warning for known unsupported ACK/NAK operations, for `Source.Reply` enabled without reply support, and for a source with unknown capabilities. Warnings must not reject startup or alter existing no-op behavior.
- Follow existing Go naming, error/logging, package, and formatting patterns. Do not add a dependency or alter settlement/retry semantics beyond the accepted warnings and runner API break.

## Phases

### Phase 1 — Introduce the settlement-free runner input

**Goal:** Runners can process and mutate pipeline data without receiving the original source settlement handle.

**Depends on:** None.

**Analysis objectives:** O2.

**Approach:** Add the wrapper in `src/message`, change the public Runner interface, pass the wrapper from the bridge, and migrate all in-tree runner implementations and consumers. Preserve bridge-owned source settlement and existing processing/final-ACK behavior.

- [x] Add `RunnerInput` with only the required data/metadata accessors and focused forwarding tests. <!-- c1 -->
- [x] Change `connectors.Runner.Process` and the bridge invocation to use `*message.RunnerInput`. <!-- c2 -->
- [x] Migrate every in-tree runner implementation and runner factory/test double. <!-- c3 -->
- [x] Migrate bridge tests, runner tests, and benchmarks; keep source-envelope assertions in bridge-owned test code. <!-- c4 -->
- [x] Run affected package tests and build/type-check the migrated packages. <!-- c5 -->

### Phase 2 — Report configured source settlement capabilities

**Goal:** Source ACK/NAK/reply support is discoverable without changing existing no-op behavior or implying redelivery.

**Depends on:** None; independent of Phase 1.

**Analysis objectives:** O1.

**Approach:** Add the optional provider and implement it for every built-in source, including configuration-dependent modes. Have bridge initialization emit the accepted warnings; leave unknown external providers and unsupported operations on the existing warning-and-continue path.

- [x] Add the optional capability contract to `src/connectors/source.go` with precise semantics for the three separate fields. <!-- c6 -->
- [x] Implement capability reporting for all built-in source connectors and their configured modes, including NATS modes. <!-- c7 -->
- [x] Add bridge initialization warnings for known unsupported ACK/NAK, configured unsupported reply, and unknown providers. <!-- c8 -->
- [x] Add focused tests for supported, unsupported, mode-dependent, and unknown capability reports; assert unsupported reply does not fail initialization. <!-- c9 -->
- [x] Verify settlement methods and bridge disposition behavior remain unchanged apart from diagnostics. <!-- c10 -->

### Phase 3 — Document the breaking runner migration and capability semantics

**Goal:** In-tree and external plugin authors can identify the new contract and its limits before upgrading.

**Depends on:** Phases 1 and 2.

**Analysis objectives:** O1 and O2.

**Approach:** Update README interface examples and plugin migration notes, document that bridge owns settlement, explain the optional capability provider and warning policy, and update the user-approved Project Architecture/Conventions text in `AGENTS.md`.

- [x] Update README Runner API examples and explain the required external runner plugin migration/rebuild. <!-- c11 -->
- [x] Document capability fields, warning behavior, unknown providers, and the absence of redelivery guarantees. <!-- c12 -->
- [x] Update the approved `AGENTS.md` Project block with the stable runner and source-capability conventions. <!-- c13 -->

### Phase 4 — Validation

**Goal:** Verify the public contract migration, every built-in source capability, documentation, coverage, and the complete project gate.

**Depends on:** Phases 1, 2, and 3.

**Analysis objectives:** O1 and O2.

**Approach:** Validate these cells: the `RunnerInput` method set and its data/metadata forwarding; the `connectors.Runner` signature and all in-tree runners; bridge success, processing-error, filter, and final-ACK paths; every built-in source provider including mode-dependent sources; known-unsupported and unknown warning paths; and the README/AGENTS migration text. Run the full repository test/coverage task, the required source lint and project gate, then SDT context checks. Report baseline findings separately and do not claim plugin migrations for repositories not present here.

- [!] Run the full test and coverage task; verify the project coverage report reaches at least 80% and record any affected-package gaps. (blocked: Full task test passed, but total coverage is 57.4%, below the 80% target; raising unrelated package coverage is outside this change.) <!-- c14 -->
- [!] Run `golangci-lint run ./src/...` and resolve findings caused by this change. (blocked: golangci-lint run ./src/... exits 1 with findings in unchanged files; no finding points to this change.) <!-- c15 -->
- [!] Run `task check`; report any pre-existing or environment-blocked findings separately. (blocked: task check stops at the repository lint task; its later Trivy, test, license, and Dockerfile steps did not run.) <!-- c16 -->
- [x] Run `sdt context reindex` and `sdt context lint`; record the resulting plan/analysis state. <!-- c17 -->
- [!] Perform a cold-reader check of the migration documentation; if no fresh context is available, mark that cell deferred and the claim unverified. (blocked: No fresh independent reader context is available; defer the cold-reader check and keep its claim unverified.) <!-- c18 -->

## Dependency graph

```text
Phase 1 (RunnerInput) ──┐
                        ├──> Phase 3 (documentation) ──> Phase 4 (Validation)
Phase 2 (capabilities) ─┘
```

Phases 1 and 2 are independent deliverables; Phase 3 documents both, and Validation depends on all three.

## Completion criteria

- [x] The bridge retains the only source settlement handle; no in-tree runner receives ACK/NAK or `GetOriginal` access. <!-- c19 -->
- [x] Every built-in source reports separate ACK/NAK/reply capability values; unsupported and unknown cases follow the accepted warning-and-continue policy. <!-- c20 -->
- [x] Runner migration requirements and capability limitations are documented without claiming universal redelivery. <!-- c21 -->
- [!] Full tests pass, coverage is at least 80%, required lint passes, and `task check` results are recorded. (blocked: The full tests pass, but coverage is 57.4%; source lint and task check are blocked by findings outside this change.) <!-- c22 -->

## Verification

- `task test` — full `./src/...` suite with coverage profile; inspect coverage with `go tool cover -func=coverage.out`.
- `golangci-lint run ./src/...` — required source lint.
- `task check` — formatting, project lint, Trivy, tests, licenses, and Dockerfile lint.
- `sdt context reindex` and `sdt context lint` — context consistency.
## Deviations

- [c7] The plugin source does not report capabilities because the remote plugin protocol has no capability-negotiation operation; leave its capabilities unknown and warn at startup.

## Review log
## Review

### Findings

- RunnerInput migration and settlement capability behavior: `task test` passed; all capability-provider methods have 100.0% function coverage and the bridge reporter has 93.3%. CONFIRMED
- Repository coverage target: total statement coverage is 57.4%, below the 80% target. DISPROVED
- Source lint: `golangci-lint run ./src/...` exited 1 with 16 findings in unchanged files; no baseline comparison was run. DISPROVED
- Project gate: `task check` stopped at lint with 19 findings; its later Trivy, test, license, and Dockerfile steps did not run. DISPROVED
- SDT context checks: `sdt context reindex` completed and `sdt context lint` reported zero findings. CONFIRMED
- Cold-reader migration check: no independent fresh reader was available; defer it and keep the claim unverified. UNVERIFIED
