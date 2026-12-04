---
kind: analysis
uid: 01a21b90-a9cc-7272-8e39-84963bbc2da2
title: Event-processing performance review
summary: Information-only review of throughput paths, candidate costs, missing performance evidence, and a measurement-first approach.
context: Sibling analysis of performance within the generalized-event-service review.
objective: generalized-event-service
categories:
  - research
status: active
created: 2026-11-27T05:53:15Z
updated: 2026-11-29T10:31:43Z
project: events-bridge
links:
  - analysis/20261127-065214-generalized-event-service-review.md

sources:
  - analysis/20261127-065214-generalized-event-service-review.md
plans_ids:
  - 01a21c0f-bb69-7a35-bcae-073c7d746b75
  - 01a226c1-7255-7799-8e78-50f507effb8f
---
## Problem statement
Assess where the current event-processing path may spend time or limit throughput, what evidence is missing, and which optimizations are worth testing before changing delivery semantics. This is information-only `research`; no benchmark thresholds or implementation choices have been accepted.

## Current state

- `Source.Produce` receives the configured source buffer. The bridge relays the source channel through an unbuffered cancellation-aware channel, then applies each runner with `rill.OrderedFilterMap` and the configured `Routines` value ([bridge.go](../../src/bridge/bridge.go#L172-L221), [bridge.go](../../src/bridge/bridge.go#L266-L280)).
- Expression evaluators are constructed once per runner at startup, rather than compiled for every message ([bridge.go](../../src/bridge/bridge.go#L100-L118)).
- Final source acknowledgement is processed with concurrency `1` ([bridge.go](../../src/bridge/bridge.go#L283-L291)). This preserves a simple acknowledgement path but can limit throughput when ACK latency is material.
- `RunnerMessage` protects cached data and metadata with separate mutexes. Reads can fall back to source getters; combined metadata retrieval copies maps ([message.go](../../src/message/message.go#L26-L32), [message.go](../../src/message/message.go#L68-L93), [message.go](../../src/message/message.go#L121-L132)).
- A bridge-level benchmark now exists in [bridge_bench_test.go](../../src/bridge/bridge_bench_test.go). It covers synthetic payload, runner, concurrency, and ACK-delay cases; it reports timed bridge throughput/allocations and separately observes end-to-end/ACK quantiles, active runner calls, and an unacknowledged-message proxy. Payload fixtures are preallocated outside timing, and the stub ACK is not an external transport measurement.
## Assumptions & Unknowns

- **High confidence:** no production profile, event-size distribution, throughput target, tail-latency objective, or required ordering/ACK guarantee was supplied. Performance findings below are hypotheses until measured with a representative workload.
- **Medium confidence:** preserving per-source message order is currently valuable. `OrderedFilterMap` makes that behavior explicit; changing it would be a behavior decision, not a transparent optimization.
- **Medium confidence:** individual connectors may have different delivery and batching semantics. A core-level optimization must not assume that all connectors can ACK concurrently or batch identically.

## Non-goals

No production pipeline changes, performance promises, exhaustive connector audit, or relaxation of ordering and delivery behavior.
## Investigation

- **Most concrete core candidate — sequential ACK.** `ackSource` uses `rill.ForEach(stream, 1, ...)`. If ACK calls are network-bound, this stage may cap throughput even when runners have higher concurrency. Whether it is a bottleneck depends on source ACK cost and ordering guarantees.
- **Ordering trade-off.** Each stage uses `OrderedFilterMap`; parallel runner work can still wait behind an earlier slow message to emit in order. Removing ordering could reduce head-of-line blocking but would change observable behavior.
- **Existing per-message connector costs to measure.** The connector survey found WASM compiles its module during setup but creates an instance for each message ([wasmrunner.go](../../src/connectors/wasm/wasmrunner.go#L229-L239), [wasmrunner.go](../../src/connectors/wasm/wasmrunner.go#L276-L315)). PostgreSQL exposes `BatchSize`, but its `Process` path creates a batch with one record per call ([pgsqlrunner.go](../../src/connectors/pgsql/pgsqlrunner.go#L49), [pgsqlrunner.go](../../src/connectors/pgsql/pgsqlrunner.go#L171-L172), [pgsqlrunner.go](../../src/connectors/pgsql/pgsqlrunner.go#L198-L208)); verify whether lower layers aggregate before treating this as ineffective batching. Kafka also has writer batching settings while the runner submits a message per `Process`; the writer may batch internally, so benchmark before changing it ([kafkarunner.go](../../src/connectors/kafka/kafkarunner.go#L32-L49), [kafkarunner.go](../../src/connectors/kafka/kafkarunner.go#L157-L184)).
- **Cancellation mismatch worth validating.** The inspected PostgreSQL process path uses `context.Background()`, while plugin and WASM runners use per-message timeout contexts. This may delay shutdown or ignore upstream cancellation in PostgreSQL processing ([pgsqlrunner.go](../../src/connectors/pgsql/pgsqlrunner.go#L171-L172), [pluginrunner.go](../../src/connectors/plugin/pluginrunner.go#L66-L68), [wasmrunner.go](../../src/connectors/wasm/wasmrunner.go#L312-L315)). The connector survey was representative, not exhaustive.
- **Logging candidate.** The main logger is configured at Debug level, and the runner path logs when an `IfExpr` is false. If this condition is common on high-volume traffic, enabled per-message debug output can add CPU and I/O ([main.go](../../src/main.go#L67-L75), [bridge.go](../../src/bridge/bridge.go#L232-L242)).
- **Small clarity issue, not a performance finding.** `min(cfg.Routines, 1)` is backed by a helper that returns at least `1`, not a mathematical minimum; positive configured values are preserved ([bridge.go](../../src/bridge/bridge.go#L270-L277), [bridge.go](../../src/bridge/bridge.go#L340-L345)). Rename or replace it for clarity, but do not count it as a hotspot.
- **Backpressure has value.** The unbuffered relay adds a channel handoff, but it also bounds in-flight work and observes cancellation. Buffering it without measuring queue growth and memory would risk hiding overload rather than solving it.

## Options considered

### Option A: Measure and optimize while preserving current semantics

- **Description:** Add a core bridge benchmark and stage-level measurements; keep ordered output and sequential ACK until profiles show a specific cost. Then optimize the measured connector or stage.
- **Pros:** Establishes a repeatable baseline; protects ordering and delivery behavior; lets routine counts and payload sizes be compared directly.
- **Cons:** Does not maximize throughput for workloads that can safely reorder, batch, or ACK concurrently.
- **Effort/risk:** Low to medium; benchmark design must model realistic sources, runner cost, message sizes, and ACK latency.
- **Outcome:** **Proposed** as the first step; no measured evidence currently justifies a semantic change.

### Option B: Add explicit high-throughput modes

- **Description:** Offer opt-in unordered processing, concurrent ACK, connector-level batch contracts, or reusable WASM instances where supported.
- **Pros:** Could improve throughput and reduce per-event overhead for suitable workloads.
- **Cons:** Risks reordering, partial batch failure ambiguity, changed retry behavior, shared mutable WASM state, and connector-specific inconsistency.
- **Effort/risk:** Medium to high; each mode needs clear per-connector guarantees and compatibility tests.
- **Outcome:** **Proposed** only after benchmarks identify the bottleneck and a user confirms the required ordering/delivery trade-off.

## Evidence / sources

- Core: [bridge.go](../../src/bridge/bridge.go), [message.go](../../src/message/message.go), [main.go](../../src/main.go).
- Representative connectors: [WASM runner](../../src/connectors/wasm/wasmrunner.go), [PostgreSQL runner](../../src/connectors/pgsql/pgsqlrunner.go), [Kafka runner](../../src/connectors/kafka/kafkarunner.go), and [plugin runner](../../src/connectors/plugin/pluginrunner.go).
- Initial benchmark inventory derived with `sdt find 'src/**/*_bench_test.go'` listed four connector benchmarks and no bridge benchmark. The core bridge benchmark is now in [bridge_bench_test.go](../../src/bridge/bridge_bench_test.go); its synthetic matrix and results are recorded in [the baseline plan](../plan/20261127-091202-event-processing-performance-baseline.md).
## Risks and unknowns

- Optimize only after recording throughput, p50/p95/p99 latency, allocations/heap, queue depth, and ACK latency for the target workload; no threshold can be inferred from this repository.
- Any change to ordering, ACK concurrency, batching, retries, or instance reuse must state its failure and cancellation semantics first.
- The connector findings cover representative modules, not every implementation; do not generalize one connector's cost or behavior to the whole service.
## Verification update

- **PostgreSQL batching — confirmed limitation:** `PGSQLRunner.Process` invokes `InsertRecord` with a one-record `BatchRecords` slice for each message. `InsertRecord` chunks only the slice supplied to that call and does not aggregate records across calls, so the configured `BatchSize` does not batch distinct pipeline messages on the current runner path ([pgsqlrunner.go](../../src/connectors/pgsql/pgsqlrunner.go#L171-L212), [insert.go](../../src/connectors/pgsql/connect/insert.go#L15-L43)).
- **Runner cancellation — core contract gap:** `Runner.Process` receives only a message, so the bridge run context cannot be propagated through the interface. PostgreSQL uses a plain background context in `Process`; plugin and WASM create their own timeout contexts from `context.Background()`, which bound execution but do not inherit pipeline cancellation. The PostgreSQL path has no per-message timeout in `Process`; connector-wide behavior still needs a bounded survey ([runner.go](../../src/connectors/runner.go#L10-L13), [pgsqlrunner.go](../../src/connectors/pgsql/pgsqlrunner.go#L171-L172), [pluginrunner.go](../../src/connectors/plugin/pluginrunner.go#L66-L68), [wasmrunner.go](../../src/connectors/wasm/wasmrunner.go#L312-L315)).
- **Synthetic bridge baseline:** five repeats across 18 cases on Go 1.27.4/darwin-arm64 (Apple M2). A 1 ms in-memory ACK delay yielded 783-793 messages/s and ACK p95 of about 1.27-1.30 ms across the tested payload/runner variants; the complete per-case table is in [the baseline plan](../plan/20261127-091202-event-processing-performance-baseline.md).
- **Limits:** the no-op runner configured for four routines still observed only one active `Process` call. ACK samples include the configured sleep and in-memory adapter, while the unacknowledged-message proxy includes a potentially blocked source send; none of these numbers represent deployment telemetry.

## Objectives

- [ ] P1 Establish and record a reproducible bridge-level performance baseline for documented workload scenarios, including throughput, latency, allocations, queue depth, and ACK cost, while preserving current ordering and delivery behavior. <!-- c1 -->
## User direction (2026-11-27)

- The user accepts a breaking change to pass cancellable context through `Runner.Process` and migrate all runners, but chose to defer execution. This is a cancellation/lifecycle direction, not a throughput optimization; planning and correctness tests do not require a performance benchmark.
- No representative workload or ordering/delivery target was supplied. ACK concurrency, relaxed ordering, batching, WASM reuse, and buffer/backpressure changes remain benchmark-gated.
- Overall follow-up scope and plugin behavior preferences are recorded in [the utility and architecture analysis](./20261127-065315-event-service-utility-and-architecture.md). 

## User direction update (2026-11-29)

The user asked to proceed with runner cancellation, lifting the earlier deferral. The implementation and validation are tracked in [the runner cancellation plan](../plan/20261129-110221-runner-cancellation-propagation.md); this lifecycle change does not require a performance benchmark or alter throughput behavior.
