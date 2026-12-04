---
kind: plan
uid: 01a2288f-c8b7-72a3-bb6a-303f4a2c2973
summary: Apply indexed EB_RUNNERS environment values to existing runner entries while preserving the ordered slice, with explicit invalid-index errors and loader tests.
context: Implement the accepted scope from the indexed runner environment override analysis.
objective: indexed-runner-env-overrides
status: active
created: 2026-11-29T18:27:21Z
updated: 2026-11-29T18:55:47Z
project: events-bridge
links:
  - analysis/20261129-192523-indexed-runner-environment-overrides.md

sources:
  - analysis/20261129-192523-indexed-runner-environment-overrides.md

analysis_id: 01a2288d-fbee-71be-bdb7-4d9a18563a9b
---
## Objective
Make `EB_RUNNERS__<index>__...` environment values update a preconfigured runner by zero-based index while preserving the ordered slice, its cardinality, and all unmentioned values. Reject invalid indexes instead of producing an incomplete pipeline.

## Constraints and assumptions
- The configuration file or inline content remains the source of the runner list and order; environment variables patch existing entries only.
- Keep the existing `EB_` prefix, lowercase normalization, double-underscore nesting, precedence, and final Koanf unmarshal behavior for other configuration values.
- Apply this to both file and inline configuration loaders through their shared `loadEnv` helper.
- Use existing Koanf and test dependencies only; no dependency or config schema change.

## Out of scope
- Creating, appending, removing, or reordering runners through environment variables.
- Indexed overrides for other slices, strict unknown-key rejection, and legacy singular `runner`/`target` aliases.
- Changes to connector-specific option schemas or runner construction.

## Design contract (style, architecture, dependencies)
- Keep the change in `src/config/config.go`: use Koanf's environment provider and key normalization, but extract indexed top-level `runners` paths from the ordinary merge and overlay them onto the existing runner entries before final unmarshal. Recursively merge nested maps and replace only specified leaves.
- Reject nonnumeric and out-of-range runner indexes with an error naming the offending index and configured runner count. Do not silently ignore malformed input or create zero-valued runners.
- Add focused coverage in the existing `src/config/config_test.go` using `t.Setenv` and `testify/require`; do not add a test framework.
- Document the zero-based syntax and existing-entry constraint in the README and the loader comment; add the dated change-log entry.
- Use the installed Koanf v2.4.1 API; its environment provider already parses nested paths, while its default merge overwrites slices. No new library is needed for this narrowly scoped overlay.

## Phases

### Phase 1 — Add regression coverage
Goal: Capture indexed override behavior and invalid-index handling in tests before changing the loader.
Depends on: none.
Covers: O1, O2.
Approach: Extend the existing file-loader override scenario and add inline-loader and invalid-index cases, asserting cardinality, order, changed leaf values, and unchanged sibling fields.
- [x] Verify `EB_RUNNERS__1__OPTIONS__SUBJECT` changes only the second runner's subject in file-based config while retaining both runners and the first runner's values. <!-- c1 -->
- [x] Verify the same behavior through inline YAML/JSON content loading. <!-- c2 -->
- [x] Verify an index beyond the configured runner slice returns an explicit error instead of yielding a partial/zero-valued runner. <!-- c3 -->

### Phase 2 — Apply indexed runner overlays and document the contract
Goal: Preserve normal environment merging while applying indexed runner maps to the configured slice.
Depends on: Phase 1.
Covers: O1, O2.
Approach: Exclude only indexed top-level runner keys from the ordinary Koanf environment load; read them with the same provider/normalization, overlay map patches into existing runner entries, and surface malformed/out-of-range indexes. Update README, loader comments, and the dated change log.
- [x] Preserve the current environment provider behavior for non-runner keys and parse indexed runner keys without replacing the configured slice. <!-- c4 -->
- [x] Deep-merge nested runner maps, preserve order/count and unmentioned values, and return a clear error for invalid indexes. <!-- c5 -->
- [x] Add the README example and clarify that indexes are zero-based and must already exist in the configured list. <!-- c6 -->
- [!] Record the implementation in `context/changes/2026-11-29.md`. (blocked: The dated change-log file is not a recognized SDT document type: sdt context edit reports unknown type, while sdt edit refuses corpus paths. No supported write path was found; do not edit the corpus outside SDT.) <!-- c7 -->

### Phase 3 — Validation
Goal: Verify the loader contract, package coverage, race safety, repository lint/gate, and SDT documents.
Depends on: Phase 2.
Covers: O1, O2.
Approach: Run the complete configuration package suite with coverage and race detection, then repository lint and `task check` sequentially; finish with SDT reindex/lint.
Validation cells:
1. File YAML with two ordered runners and an indexed override; assert the selected leaf changes and sibling fields/order/cardinality remain intact.
2. Inline YAML and JSON with the same override; assert identical preserved-list behavior.
3. Invalid index beyond the list; assert an explicit error names the index/count.
4. Configuration package coverage from `mise exec -- go test -count=1 -coverprofile=context/tmp/config.cover ./src/config/...`; inspect with `mise exec -- go tool cover -func=context/tmp/config.cover` and require at least 80% total coverage.
5. Race test `mise exec -- go test -race -count=1 ./src/config/...`.
6. Sequential repository checks: `mise exec -- golangci-lint run ./src/...`, then `mise exec -- task check`; report each result and any existing blockers.
7. `sdt context reindex` and `sdt context lint`; report findings without claiming a clean baseline if existing findings remain.
- [x] Run and record every validation cell, including exact outcomes and coverage. <!-- c8 -->
- [x] Reindex and lint the SDT corpus; close the plan only after the verify-step. <!-- c9 -->

## Dependency graph
Phase 1 → Phase 2 → Phase 3 (Validation)

## Completion criteria
- File and inline configuration tests prove indexed overrides preserve runner order, cardinality, and unmentioned fields.
- Invalid indexes fail explicitly; no out-of-range entry is silently accepted or synthesized.
- The configuration package retains at least 80% total coverage.
- Repository lint and `task check` outcomes are recorded separately.
- README, inline loader docs, and dated change log describe the implemented behavior accurately; no new dependency is added.

## Review

Verify-step protocol: each finding ends as **CONFIRMED**, **DISPROVED**,
**UNVERIFIED** or **DISCREPANT**, with evidence (command output, file path).
An independent pass validates findings; the author of the phase does not self-approve.

### Findings

- [ ] Indexed overrides preserve the configured runner order, count, and unmentioned values in file-based and inline YAML/JSON tests; configuration tests pass. — CONFIRMED <!-- c10 -->
- [ ] Invalid nonnumeric, out-of-range, and unconfigured runner indexes return explicit errors. — CONFIRMED <!-- c11 -->
- [ ] Configuration package coverage is 87.9%, the race suite passes, and the application build passes. — CONFIRMED <!-- c12 -->
- [ ] golangci-lint reports 0 issues; the repository task check is not green because hadolint reports docker/Dockerfile:76 DL3025. — DISPROVED <!-- c13 -->
- [ ] The dated change-log entry is not written: the SDT corpus editor rejects context/changes as an unknown type, and the generic editor refuses corpus paths. — DISPROVED <!-- c14 -->
- [ ] sdt agent gate --record could not execute a project gate because .sdt.yaml declares no gate list. — DISPROVED <!-- c15 -->
- [ ] Passed: mise exec -- go test -count=1 -coverprofile=context/tmp/config.cover ./src/config/...; go tool cover reports 87.9% total coverage against the 80% minimum. — CONFIRMED <!-- c16 -->
- [ ] Passed: mise exec -- go test -race -count=1 ./src/config/... . — CONFIRMED <!-- c17 -->
- [ ] Passed: mise exec -- golangci-lint run ./src/... (0 issues). — CONFIRMED <!-- c18 -->
- [ ] Passed: mise exec -- task build. — CONFIRMED <!-- c19 -->
- [ ] sdt context reindex completed and sdt context lint reported 0 critical, 0 warning, and 0 suggestion findings. — CONFIRMED <!-- c20 -->
- [ ] mise exec -- task check failed at hadolint: docker/Dockerfile:76 DL3025 warning; Trivy and license checks also reported findings or warnings. — DISPROVED <!-- c21 -->
- [ ] The final sdt context lint supersedes the earlier zero-finding result: it reports 1 WARNING because the blocked change-log item makes the active plan derivably completed; do not sync or close until the user resolves that blocker. — CONFIRMED <!-- c22 -->

### Gate

2026-11-29T18:55:09Z (sdt agent gate) — excluded
Schema: 1; revision: 2ea438fa7c6f3a2c1484ff8732d9a23bc6544302; dirty: true; config SHA-256: d5eef86de366041891b03cabdd0e400478ef99549e5d7f0929a696eda6774adc
