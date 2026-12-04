---
kind: plan
uid: 01a21d73-b0b1-7251-ae4a-424e9968d9a7
summary: Repair configuration test fixtures to use the current source+runners schema and require non-skippable assertions, without changing production loader behavior.
context: Implement the accepted Option A from the configuration test fixture correction analysis.
objective: config-test-fixture-correction
status: completed
created: 2026-11-27T14:40:50Z
updated: 2026-11-27T15:06:18Z
project: events-bridge
links:
  - analysis/20261127-153401-configuration-test-fixture-correction.md

sources:
  - analysis/20261127-153401-configuration-test-fixture-correction.md

analysis_id: 01a21d6d-71f5-72f1-9749-2302c8c44e28
---
## Objective
Repair configuration test fixtures and assertions so they enforce the documented current `source` plus ordered `runners` contract, including source environment overrides. Keep the loader and runtime behavior unchanged.

## Constraints and assumptions
- Test only the current `source` and `runners` schema; do not introduce legacy aliases for singular `runner` or `target` keys.
- Keep source environment override coverage and assert the exact ordered runner chain. The attempted `EB_RUNNERS__1__OPTIONS__SUBJECT` override produced a single zero-valued runner; supporting indexed runner overrides would require a loader behavior change and is deferred to a separate analysis.
- Keep changes in `src/config/config_test.go` and the dated change log; no dependencies, benchmarks, or production code changes.
- Require exact runner counts, types, and values rather than guarding assertions on slice length.

## Out of scope
- Configuration loader changes, strict rejection of unknown keys, backward-compatibility aliases, and runtime behavior changes.
- Indexed runner environment override support; the loader behavior requires separate investigation.
- Performance measurements or benchmark thresholds.

## Design contract (style, architecture, dependencies)
- Keep the work test-only and use the existing `testify/require` assertions and test helpers in `src/config/config_test.go`.
- Represent YAML and JSON fixtures with top-level `source` and `runners`; runner entries use the existing ordered list schema.
- Rename local fixture constants that describe the source or runner list so their names match the current schema.
- Add no libraries or production abstractions. Format the touched Go test file with `gofmt`.

## Phases

### Phase 1 — Repair fixtures and require the current contract
Goal: Replace stale fixtures and make runner decoding and source environment override assertions mandatory.
Depends on: none.
Covers: `config-test-fixture-correction`.
Approach: Update only `src/config/config_test.go`; preserve the existing test cases while replacing singular keys, removing irrelevant target fragments, and asserting the exact runner list and values.
- [x] Convert the YAML file/environment-override fixture to `source` plus two ordered `runners`; assert both types and options, including the source override and NATS runner at index 1. <!-- c1 -->
- [x] Convert YAML and JSON content fixtures to the current schema and assert exact runner counts, types, and option values without conditional guards. <!-- c2 -->
- [x] Replace singular keys in CLI/environment precedence fixtures, remove irrelevant target fragments from validation and file-from-environment fixtures, and rename misleading fixture constants. <!-- c3 -->
- [x] Audit `src/config/config_test.go` for obsolete top-level `runner`/`target` fixture keys and confirm the loader remains untouched. <!-- c4 -->

### Phase 2 — Validation
Goal: Verify the affected configuration package, required coverage, repository checks, and SDT corpus state.
Depends on: Phase 1.
Covers: `config-test-fixture-correction`.
Approach: Run the full `src/config` package tests with coverage and race detection, then the required repository lint and task gates; record exact outcomes and any pre-existing blockers.
Validation cells:
1. File YAML with source plus CLI/NATS runners and a source environment override; verify runner values and ordering remain intact.
2. YAML and JSON inline loading with exact runner-list cardinality, types, and options.
3. Validation-error, environment/CLI precedence, and config-file-from-environment fixtures using only the current schema.
4. Coverage from `go test -count=1 -coverprofile=./tmp/config.cover ./src/config/...`, confirmed with `go tool cover -func=./tmp/config.cover` at 80% or higher.
5. Race test `go test -race -count=1 ./src/config/...`, `golangci-lint run ./src/...`, and `task check`; report each result separately.
6. Dated change log update, `sdt context reindex`, and `sdt context lint`.
- [x] Format `src/config/config_test.go`, run the package coverage suite, and verify coverage is at least 80%. <!-- c5 -->
- [x] Run the package race test, repository lint, and `task check`; record exact outputs and any gates not reached. <!-- c6 -->
- [x] Update `context/changes/2026-11-27.md`, reindex and lint the SDT corpus, and record the review verdicts. <!-- c7 -->

## Dependency graph
Phase 1 -> Phase 2 (Validation)

## Completion criteria
- The affected configuration tests use only the documented `source` plus `runners` shape.
- The YAML override test asserts the source environment override and fails if the runner list, order, or values are broken; YAML and JSON content tests cannot pass without the required runners.
- The configuration package test coverage is at least 80%, or the shortfall is explicitly reported without claiming completion.
- Repository lint and `task check` results are recorded, and SDT reindex/lint report no new findings.
- No production configuration behavior or compatibility policy changes.

## Review log
- 2026-11-27: Removed indexed runner environment override from this test-only plan after the executed test produced a one-element zero-valued runner. Supporting it would require a loader behavior change outside Option A; the fixture retains source override and exact runner-list checks, and indexed runner override behavior is deferred to separate analysis.

## Review
### Findings
- [ ] Config fixtures use the current source plus runners shape, and exact runner-list assertions are mandatory. — CONFIRMED <!-- c8 -->
- [ ] Configuration package coverage is 86.6%, above the required 80% threshold; package race tests pass. — CONFIRMED <!-- c9 -->
- [ ] The indexed runner environment override was excluded after a two-runner fixture decoded to one zero-valued runner; supporting it would require an out-of-scope loader change. — CONFIRMED <!-- c10 -->
- [ ] Repository-wide golangci-lint and task check fail on existing findings outside the test change; task check stops at lint. — CONFIRMED <!-- c11 -->

### Gate

2026-11-27T15:05:47Z (sdt agent gate) — excluded
Schema: 1; revision: 5bef6e49494946ba2be059f720b8c88c57c21d78; dirty: true; config SHA-256: d5eef86de366041891b03cabdd0e400478ef99549e5d7f0929a696eda6774adc
