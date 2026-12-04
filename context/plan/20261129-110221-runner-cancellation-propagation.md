---
kind: plan
uid: 01a226c1-7255-7799-8e78-50f507effb8f
summary: Propagates bridge cancellation through the public runner contract and built-in connectors while preserving configured operation deadlines and settlement behavior.
context: User approved the breaking Runner.Process context API and asked to proceed.
objective: runner-cancellation
status: completed
created: 2026-11-29T10:02:21Z
updated: 2026-11-29T10:45:54Z
project: events-bridge
links:
  - analysis/20261127-065315-event-processing-performance-review.md
  - analysis/20261127-065315-event-service-utility-and-architecture.md
  - notes/20261129-114523-lessons.md

sources:
  - analysis/20261127-065315-event-processing-performance-review.md

analysis_id: 01a21b90-a9cc-7272-8e39-84963bbc2da2
tasks_ids:
  - 01a226c1-8f3e-7600-a66c-1a260e7f0a87
---

## Objective
Propagate the cancellation context from EventsBridge.Run through every runner so shutdown can stop in-flight processing wherever the connector API supports cancellation. Preserve configured operation deadlines and existing message settlement behavior.

## Constraints and assumptions
- The user approved a breaking public Runner.Process context API and migration of all in-tree runners; external Go runner plugins must rebuild against the new interface.
- Use the standard library API `Process(context.Context, *message.RunnerInput) error`; add no dependencies or compatibility shim.
- Derive configured per-operation timeouts from the supplied context, never from context.Background, so cancellation and the configured deadline both apply.
- Preserve the existing runner-error path: processing cancellation is an error and the bridge NAKs the message; do not ACK an interrupted message or change settlement semantics.
- Pass context to context-aware client APIs. For APIs without cancellation support, check cancellation before work and interrupt waits where supported; do not claim an already-started operation was canceled if its API cannot stop it.
- No ordering, retry, batching, source, or shutdown-close policy changes are in scope.

## Design contract
The bridge passes its Run context through each ordered runner stage. Every built-in runner accepts that context, uses it for downstream operations where available, and layers existing configured timeouts on top of it. Pure in-memory runners must honor an already-canceled context before processing. Update all in-tree callers, test doubles, benchmarks, and plugin examples. Update the README migration note to require external runner implementations to accept the context parameter.

## Phases

### Phase 1 — Propagate cancellation through the bridge contract

### Phase 2 — Migrate built-in runners and callers

### Phase 3 — Document and verify the breaking migration

## Validation
Run the affected bridge and connector package tests, then `go test ./src/...`; measure coverage and report whether the 80% target is met. Run `golangci-lint run ./src/...` and `task check`, recording any unrelated baseline failures separately. Reindex and lint the SDT corpus after updating the plan and change log.

## Deviations

## Review
### Findings
### Gate}

### Gate

2026-11-29T10:37:08Z (sdt agent gate) — excluded
Schema: 1; revision: 2577c3dce0b52fcfe3ba06265177263af4faabeb; dirty: true; config SHA-256: d5eef86de366041891b03cabdd0e400478ef99549e5d7f0929a696eda6774adc

2026-11-29T10:43:24Z (sdt agent gate) — excluded
Schema: 1; revision: 2577c3dce0b52fcfe3ba06265177263af4faabeb; dirty: true; config SHA-256: d5eef86de366041891b03cabdd0e400478ef99549e5d7f0929a696eda6774adc
