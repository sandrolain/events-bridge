---
kind: plan
uid: 01a22231-4418-709b-9490-27d3c5c68815
summary: Migrate the MongoDB connector and tests to Go driver v2.10.1 while preserving behavior. Validate compatibility with unit/integration coverage and the project delivery gates.
context: Implementation authorized after v2.10.1 toolchain and server compatibility verification.
objective: mongo-driver-v2-migration
status: completed
created: 2026-11-28T12:46:23Z
updated: 2026-11-29T09:42:14Z
project: events-bridge
links:
  - analysis/20261128-133510-mongodb-go-driver-v2-migration-compatibility.md

sources:
  - analysis/20261128-133510-mongodb-go-driver-v2-migration-compatibility.md

todos:
  - mongo-driver-v2-migration

analysis_id: 01a22226-ffd4-74bc-a99a-b1794c80ae22
---

## Objective

Migrate the MongoDB connector and its tests from driver v1.17.10 to `go.mongodb.org/mongo-driver/v2 v2.10.1` while preserving current behavior. This single plan covers analysis objectives O1 and O2; no sibling migration scope is deferred.

## Constraints and assumptions

- The repository uses Go 1.27.4 and MongoDB 7 in integration tests; the tagged driver requirements are Go 1.25+ and MongoDB 4.4+.
- The v1 `mongo.Connect` context parameter was ineffective by upstream contract. Preserve contexts for ping, queries, change streams, and disconnect.
- The four integration test calls using `*message.RunnerMessage` are a pre-existing compile blocker; update them to the established `message.NewRunnerInput` contract without changing production runner interfaces.
- Baseline unit tests pass at 31.5% package coverage. Reach the repository-required 80% MongoDB package coverage with the package test matrix; if integration environment prevents it, record the exact shortfall rather than claiming success.
- No user-facing behavior or data format changes are intended.

## Out of scope

No MongoDB schema/configuration/event-contract changes, no other connector migrations, no dependency-wide refresh, no benchmark, and no unrelated test cleanup. The stale integration `RunnerInput` call-site correction is included only to unlock this migration validation.

## Design contract (style, architecture, dependencies)

- Change only the MongoDB driver module to the v2 path and pin v2.10.1; do not upgrade unrelated dependencies. Run `go mod tidy` and inspect the resulting manifest for unrelated changes.
- Keep existing source/runner/message boundaries and error handling. Follow current Go formatting and connector test patterns.
- After the manifest update, read the installed API with `go doc` before changing callers. Migrate the removed `bson/primitive` package into the installed `bson` API and adapt `mongo.Connect` to its v2 signature; do not infer option-builder signatures from memory.
- The v2 default decodes nested documents into `bson.D`, while the source metadata mapper expects `bson.M`. Set `DefaultDocumentM` on the source client options to preserve the v1 decoded shape, and update integration replica-status checks to accept the v2 `bson.D` representation.
- Preserve meaningful operation contexts and timeout options at the operations that use them. Do not add replacement timeout machinery around `mongo.Connect`.
- Use existing MongoDB unit and integration test files; add only focused regression tests needed by the migration.
## Phases

### Phase 1 — Upgrade production connector

**Goal:** Move the production MongoDB connector to the installed v2.10.1 API without changing its behavior.

**Depends on:** None.

**Analysis objectives:** O1.

**Approach:** Update the module requirement, inspect the installed API, and migrate MongoDB production imports, BSON types, connection calls, and options in place.

- [x] Replace the v1 module requirement with `go.mongodb.org/mongo-driver/v2 v2.10.1` and run `go mod tidy`. <!-- c1 -->
- [x] Read the installed `mongo.Connect`, BSON type, and used option-builder API with `go doc` before editing the production callers. <!-- c2 -->
- [x] Migrate production imports and BSON primitive references to the v2 package layout. <!-- c3 -->
- [x] Remove only the obsolete context argument to `mongo.Connect`; retain contexts on meaningful operations and lifecycle calls. <!-- c4 -->
- [x] Run `go test ./src/connectors/mongodb` and resolve production migration failures without unrelated refactoring. <!-- c5 -->

### Phase 2 — Migrate and unblock MongoDB tests

**Goal:** Update MongoDB tests to v2 and make the existing integration suite compile against the current runner contract.

**Depends on:** Phase 1.

**Analysis objectives:** O1, O2.

**Approach:** Update the existing test imports and API calls, wrap runner messages using the repository-standard input adapter, and run MongoDB unit and integration tests.

- [x] Migrate unit and integration test imports, BSON primitive types, and `mongo.Connect` calls to v2. <!-- c6 -->
- [x] Change the four stale `MongoRunner.Process` inputs to `message.NewRunnerInput` without altering tested message data. <!-- c7 -->
- [x] Run the complete MongoDB unit package suite and verify BSON mapping expectations remain unchanged. <!-- c8 -->
- [x] Run the MongoDB integration suite against its configured MongoDB 7 test container. <!-- c9 -->
- [x] Add focused tests only if the migration exposes a changed or untested behavior; record coverage for the package matrix. <!-- c10 -->

### Phase 3 — Validation

**Goal:** Verify every changed code and documentation surface and record truthful delivery results.

**Depends on:** Phases 1 and 2.

**Analysis objectives:** O2.

**Validation cells:** production connector, unit tests, MongoDB 7 integration tests, module manifest, full `src` test tree, lint/format/security/license checks, and SDT analysis/plan/change-log references.

- [x] Run `go mod verify` and inspect that only the MongoDB driver dependency graph changed as required. <!-- c11 -->
- [x] Run `go test -cover ./src/connectors/mongodb` and the MongoDB integration test command; verify package coverage is at least 80% or record the blocker and exact result. <!-- c12 -->
- [x] Run `go test ./src/...` to validate all source packages against the module change. <!-- c13 -->
- [x] Run `golangci-lint run ./src/...` and formatting validation. <!-- c14 -->
- [x] Run `task check` as the complete project gate and record every failing or unavailable step. <!-- c15 -->
- [ ] Run `sdt context reindex` and `sdt context lint`; verify the analysis, plan, local driver references, and change log are consistent. (blocked: Reindex and context lint pass, but the dated change log could not be updated: the SDT CLI rejects its unsupported legacy document type, and its general write verbs refuse corpus paths.) <!-- c16 -->

## Dependency graph

Phase 1 → Phase 2 → Phase 3.

## Completion criteria

- [x] Production code and tests compile against driver v2.10.1, with MongoDB behavior preserved. <!-- c17 -->
- [x] MongoDB unit and integration checks pass, and package coverage reaches 80%. <!-- c18 -->
- [ ] Full project tests, lint, formatting, and `task check` pass; any environmental blocker is explicitly recorded. (blocked: The full project gate is blocked at lint: task check reports 19 findings and stops before later steps; the MongoDB package checks pass, but the project-wide completion criterion is not met.) <!-- c19 -->
- [ ] SDT context reindex and lint pass, and the migration TODO is closed through the plan closeout. (blocked: The plan cannot close or complete the migration TODO while c19 and c16 remain blocked; the repository-wide lint gate and dated change-log update are unresolved.) <!-- c20 -->

## Review

### Findings

- [ ] MongoDB v2 behavior, including the preserved nested BSON metadata shape and upsert operation, is covered by passing unit and integration tests. — CONFIRMED <!-- c22 -->
- [ ] The integration-tagged MongoDB package suite reaches 81.7% coverage, and the complete src test suite passes after required test assets are built. — CONFIRMED <!-- c23 -->
- [ ] The repository-wide task check completes successfully. — DISPROVED <!-- c24 -->
- [ ] The 19 repository-wide lint findings were present before this migration. — UNVERIFIED <!-- c25 -->
- [ ] The module manifest and checksums contain only the driver v1-to-v2 replacement and removal of the now-unused stats indirect dependency. — CONFIRMED <!-- c26 -->

### Verify-step

- **Completeness:** production APIs, module path, unit tests, integration runner inputs, and focused regression tests are updated; module changes and local v2 references are consistent.
- **Coherence:** the source config preserves the BSON map representation expected by the metadata mapper, confirmed by integration assertions.
- **Correctness:** MongoDB integration coverage is 81.7%; full source tests, module verification, formatting, and MongoDB-only lint pass. The repository-wide lint gate fails, so `task check` is not claimed as passed.
- **Outcome:** migration implementation is complete; the plan remains open for the repository gate blocker and the dated change-log update that the SDT CLI cannot perform for its unsupported legacy document type.
### Gate

- `go mod verify`: PASSED.
- `go test ./src/...`: PASSED after `task test` built the required test assets.
- `task test`: PASSED.
- CI formatting check: PASSED.
- `golangci-lint run ./src/connectors/mongodb`: PASSED, 0 issues.
- `golangci-lint run ./src/...`: FAILED with 16 findings outside the MongoDB connector.
- `task check`: FAILED at lint with 19 findings (14 goconst, 2 govet, 3 staticcheck); Trivy, tests, licenses, and hadolint were not reached.
- The dated change log remains unchanged because the SDT CLI does not support its legacy document type; no alternate write was made.
- User decision (2026-11-29): handle repository-wide lint findings and change-log support separately. The user later requested closure because the migration is implemented; close with unfinished checks clearly reported, not as passing.
## Todo closure

- [!] Close the todos this work answers: `mongo-driver-v2-migration`. (blocked: The MongoDB migration TODO remains open until the user decides whether the unrelated repository gate findings should be fixed or accepted as a documented exception.) (blocked: The user chose to keep the plan open and handle repository lint and change-log support separately; defer TODO closure.) <!-- c21 -->

> Closed with `--allow-unfinished` (2026-11-29): The user explicitly requested closing the plan and analysis because the migration implementation is complete. Repository-wide lint findings and the legacy dated change-log limitation remain separate, unresolved work.
