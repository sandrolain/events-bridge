---
kind: tasks
uid: 01a226c1-8f3e-7600-a66c-1a260e7f0a87
summary: Task checklist for phase 1
status: completed
created: 2026-11-29T10:02:29Z
updated: 2026-11-29T13:17:45Z
links:
  - plan/20261129-110221-runner-cancellation-propagation.md
sources:
  - plan/20261129-110221-runner-cancellation-propagation.md
project: events-bridge
plan_id: 01a226c1-7255-7799-8e78-50f507effb8f
---

## Phase 1

- [x] Change connectors.Runner.Process and bridge stages to carry the Run context; stop invoking a runner after cancellation. <!-- c1 -->
- [x] Add a bridge test proving an in-flight runner observes cancellation, Run returns context.Canceled, and the message is NAKed rather than ACKed. <!-- c2 -->

## Phase 2

- [x] Migrate every built-in runner to accept context and pass it to downstream APIs; derive existing operation timeouts from the supplied context. <!-- c3 -->
- [x] Migrate all in-repository Process callers, test doubles, benchmarks, integration tests, and plugin examples to the new signature. <!-- c4 -->
- [x] Add focused tests for cancellation and preserved timeout behavior where runner APIs can be exercised without external services. <!-- c5 -->

## Phase 3

- [x] Update README runner interface and external plugin migration guidance for the context parameter and cancellation limits. <!-- c6 -->
- [x] Run bridge and connector tests, repository tests and coverage, golangci-lint, task check, then record results and any out-of-scope baseline failures. <!-- c7 -->
- [x] Update the dated changes log and reindex/lint the SDT corpus. <!-- c8 -->

## Review

Verify-step protocol: each finding ends as **CONFIRMED**, **DISPROVED**,
**UNVERIFIED** or **DISCREPANT**, with evidence (command output, file path).
An independent pass validates findings; the author of the phase does not self-approve.

### Findings

- [x] Bridge cancellation returns context.Canceled and NAKs the interrupted message; verified by task test. — CONFIRMED <!-- c9 -->
- [x] task build successfully builds the service and all connector plugins. — CONFIRMED <!-- c10 -->
- [x] All tagged integration test packages compile via go test -c for kafka, redis, pgsql, mongodb, and nats; integration execution was not run. — CONFIRMED <!-- c11 -->
- [x] Docker-backed integration test execution completed successfully. — UNVERIFIED <!-- c12 -->
- [x] Repository test coverage meets the required 80% target; task test measured 57.5%. — DISPROVED <!-- c13 -->
- [x] golangci-lint run ./src/... and task check pass; lint reported 16 scoped findings and task check stopped at lint with 19. — DISPROVED <!-- c14 -->
- [x] README.md and context/briefing/onboarding.md document the breaking context migration and cancellation limits. — CONFIRMED <!-- c15 -->

### Gate

- `sdt agent gate --record --plan context/plan/20261129-110221-runner-cancellation-propagation.md --phase 3`: excluded; no `gate:` is declared in `.sdt.yaml`, and the CLI recorded that result in the plan.
- `task check`: failed at lint with 19 findings; later checks in the task did not run.
