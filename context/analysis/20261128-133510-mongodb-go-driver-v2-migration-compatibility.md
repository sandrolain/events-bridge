---
kind: analysis
uid: 01a22226-ffd4-74bc-a99a-b1794c80ae22
title: MongoDB Go driver v2 migration compatibility
summary: Compatibility is verified for MongoDB Go Driver v2.10.1 and the migration is authorized. The plan covers connector API updates and test validation, including a pre-existing integration compilation blocker.
context: The user authorized the driver v2 migration after compatibility verification.
objective: mongo-driver-v2-migration
categories:
  - research
status: completed
created: 2026-11-28T12:35:10Z
updated: 2026-11-29T09:42:51Z
project: events-bridge
links: [analysis/20261127-065214-generalized-event-service-review, plan/20261128-134623-mongodb-driver-v2-migration.md]

sources: [analysis/20261127-065214-generalized-event-service-review.md]
verified_against: go.mod; Go 1.27.4; src/connectors/mongodb; MongoDB 7 integration fixture; v2.10.1 tagged README and migration guide
verified_at: 2026-11-28T12:45:21Z

todos:
  - mongo-driver-v2-migration
plans_ids:
  - 01a22231-4418-709b-9490-27d3c5c68815
---
## Prior art

- The [generalized event-service analysis](20261127-065214-generalized-event-service-review.md) surveys MongoDB as a connector but does not assess dependency migrations; this analysis narrows that unaddressed topic to the Go driver v1-to-v2 migration.

## Problem statement

The open SDT TODO requests migration from `go.mongodb.org/mongo-driver` v1 to v2 after compatibility is verified. The user authorized proceeding with MongoDB v2 after the compatibility review. This analysis records the verified target, migration surface, and validation baseline for the implementation plan.

## Objectives

- O1 — Migrate the MongoDB connector and its tests from driver v1 to the selected v2 module while preserving connector behavior.
- O2 — Prove the migration through MongoDB unit and integration tests, the project test/lint gates, and clean SDT context validation; reach the required 80% MongoDB package coverage.

## Current state

- `go.mod` now directly requires `go.mongodb.org/mongo-driver/v2 v2.10.1`; `go mod verify` passes.
- The tagged v2.10.1 compatibility requirements fit Go 1.27.4 and the MongoDB 7 integration fixture.
- Production and tests use the v2 package layout. The source sets `DefaultDocumentM` to preserve the `bson.M` nested-document shape expected by its metadata mapper.
- The MongoDB unit suite passes with 37.1% unit-only coverage; the integration-tagged suite passes with 81.7% package coverage.
- The four stale integration `RunnerMessage` inputs were corrected to `RunnerInput`; `go test ./src/...` passes after generating the project-required test assets.
## Assumptions & Unknowns

- **Verified:** v2.10.1 supports this repository Go toolchain and its MongoDB 7 integration server based on the tagged compatibility requirements.
- **Verified:** v1 `mongo.Connect` context was ineffective by upstream contract; meaningful contexts remain on ping, queries, change streams, and disconnect.
- **Verified during implementation:** installed v2 signatures and option builders were checked with `go doc`; compilation and the unit/integration suites pass.
- No v1-specific production defect was established; this remains a requested major-version migration.
## Non-goals

No connector behavior, MongoDB document schema, configuration, or event contract changes; no benchmark; no migration of other connectors; and no unrelated dependency refresh. Only changes needed to compile and validate the MongoDB v2 migration are in scope, including correction of the stale integration-test inputs that blocked the original integration build.
## Investigation

- Read the open SDT TODO `mongo-driver-v2-migration` and verified that it asks for a compatibility check before migration.
- Checked the tagged v2.10.1 README and migration guide, then captured both locally under [`context/refs/mongodb-go-driver/`](../refs/mongodb-go-driver/).
- Compared the documented Go and server minimums with the repository Go 1.27.4 toolchain and MongoDB 7 integration fixture.
- Mapped the connector imports, BSON primitive types, `mongo.Connect` calls, and option builders; verified the installed v2 API with `go doc` before editing callers.
- The pre-migration unit suite passed at 31.5% coverage. Integration compilation was blocked by four stale `RunnerMessage`/`RunnerInput` calls, which were corrected as part of this migration.
## Assessment

The migration was implemented under the linked plan. MongoDB unit and integration suites pass, with 81.7% package coverage in the integration-tagged run; the full source test suite, module verification, formatting check, and MongoDB-only lint also pass. The repository-wide `task check` remains blocked at lint by findings outside the MongoDB connector, so the complete project gate is not claimed as passed.
## Plans

1. `mongodb-driver-v2-migration` — Upgrade the MongoDB connector and test surface to driver v2.10.1 and validate compatibility (O1, O2).

## Evidence / sources

- [`go.mod`](../../go.mod) — current driver requirement and Go toolchain.
- [MongoDB connector source and tests](../../src/connectors/mongodb) — migration surface and integration baseline.
- [Driver v2.10.1 migration guide](../refs/mongodb-go-driver/migration-2.0-v2.10.1.md) — tagged official API migration details.
- [Driver v2.10.1 README](../refs/mongodb-go-driver/README-v2.10.1.md) — tagged Go and MongoDB server requirements.
- [Driver v2.10.1 release](https://github.com/mongodb/mongo-go-driver/releases/tag/v2.10.1) — selected release.
- SDT TODO `mongo-driver-v2-migration` — open migration candidate.
- [Generalized event-service analysis](20261127-065214-generalized-event-service-review.md) — prior connector survey; it does not assess driver migration.

## Risks and unknowns

- Resolved: v2 nested-document decoding defaults to `bson.D`; the source configures `DefaultDocumentM`, and integration assertions verify metadata mapping.
- Resolved: the removed `mongo.Connect` context was ineffective in v1; operation and lifecycle contexts remain at their meaningful call sites.
- Remaining gate: source-wide lint reports 16 findings outside the MongoDB connector, and `task check` reports 19 across source and tester paths before stopping at lint. Whether those findings predate this migration is unverified without a baseline comparison; later `task check` steps did not run.
## Implementation and verification outcome

- Migrated the MongoDB connector from driver v1.17.10 to v2.10.1 and retained the existing nested BSON metadata shape with `DefaultDocumentM`.
- Updated the integration runner inputs and added exercised filter-building cases plus an end-to-end upsert integration test.
- `go test -count=1 -cover ./src/connectors/mongodb`: passed, 37.1% unit-only coverage. `go test -count=1 -tags=integration -coverprofile=./tmp/mongodb-v2-validation-baseline/mongodb.cover -covermode=atomic ./src/connectors/mongodb`: passed, 81.7% package coverage.
- `go test ./src/...` and `task test`: passed after building the repository-required WASM and plugin test assets.
- `go mod verify`, the CI formatting check, and `golangci-lint run ./src/connectors/mongodb`: passed. Manifest comparison shows only the driver v1-to-v2 replacement and removal of the now-unneeded indirect `github.com/montanaflynn/stats` dependency.
- `golangci-lint run ./src/...` reported 16 findings outside the MongoDB connector. `task check` stopped at its lint step with 19 findings across source and tester paths; later gate steps did not run. The repository-wide gate is therefore not recorded as passed.

> Closed with `--allow-unfinished` (2026-11-29): The user explicitly requested closing the analysis after the migration implementation was completed. The repository-wide task check remains blocked at lint, and the date-based change log remains unmodified because its legacy document type is unsupported by the SDT CLI.
