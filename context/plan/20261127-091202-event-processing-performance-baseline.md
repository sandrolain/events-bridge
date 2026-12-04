---
kind: plan
uid: 01a21c0f-bb69-7a35-bcae-073c7d746b75
summary: Create a reproducible core performance baseline and identify measured bottlenecks while preserving ordering and delivery behavior.
context: First execution plan derived from the event-processing performance review; no production workload targets or delivery changes have been accepted.
objective: generalized-event-service
status: completed
created: 2026-11-27T08:12:02Z
updated: 2026-11-27T10:57:48Z
project: events-bridge
links:
  - analysis/20261127-065315-event-processing-performance-review.md

sources:
  - analysis/20261127-065315-event-processing-performance-review.md

analysis_id: 01a21b90-a9cc-7272-8e39-84963bbc2da2
tasks_ids:
  - 01a21c35-cc51-7b89-92dc-56d124d02195
---
## Objective

Establish a repeatable, evidence-based baseline for the core event-processing path and identify the measured bottleneck for documented workload scenarios. Preserve ordered processing, backpressure, and sequential source acknowledgement; this plan produces measurements and a follow-up decision, not an optimization.

## Constraints and assumptions

- No production event-size distribution, throughput target, latency objective, or delivery requirements were supplied. Request representative workload data before claiming production relevance. If none is available, label chosen cases as synthetic and set no pass/fail performance threshold.
- Keep the existing `OrderedFilterMap` behavior, runner concurrency configuration, unbuffered cancellation-aware relay, and ACK concurrency unchanged during baseline collection.
- The analysis verification confirms that PostgreSQL `BatchSize` does not combine distinct messages in the current runner path and that runner contexts do not inherit bridge cancellation. Measure the current path; do not implement batching or change the runner contract in this plan.
- Queue depth from a test harness is a controlled in-flight proxy, not a production metric. State its definition and do not present it as observed deployment telemetry.
- Any later optimization that changes ordering, ACK concurrency, batching, retries, or cancellation semantics requires a separate plan and an explicit delivery contract.
- Cold-reader review of this plan was deferred at creation because no fresh independent context was available; its clarity from a cold start remains unverified until Phase 4.

## Out of scope

- Unordered processing, concurrent ACK, or changes to retry and failure behavior.
- Cross-message PostgreSQL batching, connector context propagation, reusable WASM instances, or production metrics instrumentation.
- Exhaustive connector benchmarking, architecture expansion to graph pipelines, and new performance promises.

## Design contract (style, architecture, dependencies)

- Add a test-only benchmark in `src/bridge/bridge_bench_test.go`, following Go `testing.B` and the repository suffix convention. Do not change production interfaces or add third-party dependencies for measurement.
- Reuse the bridge package test helpers and `testutil` message adapter. Use deterministic in-memory source, runner, and ACK behavior so the core pipeline benchmark can run without external services.
- Exercise the real relay, ordered runner stages, and sequential ACK path. Keep synthetic runner work, payload size, routine count, and ACK delay explicit in benchmark names or reported labels.
- Report throughput and allocation metrics through Go benchmarks; collect per-message latency quantiles and test-only in-flight counts in a separate controlled measurement so their instrumentation overhead is visible. Record environment, scenario parameters, repetitions, and command lines with results.

## Phases

### Phase 1: Define workload and measurement contract

**Goal:** Define the benchmark cases and metric meanings without inventing production requirements.

**Depends on:** None.

**Covers:** P1.

**Approach:** Request representative payload sizes, event rates, ACK latency, and ordering requirements. If unavailable, choose explicitly documented synthetic small, medium, and large payload cases and controlled runner/ACK scenarios. Record the limitations and keep results descriptive rather than threshold-based.

**Measurement contract for this execution:** No production workload or target values were supplied. Use synthetic payload sizes of 256 B, 4 KiB, and 64 KiB; runner concurrency values 1 and 4; and ACK delays of 0 and 1 ms. Compare pass-through and one deterministic no-op runner where the harness permits. Throughput is completed messages per elapsed second; p50/p95/p99 are sampled end-to-end per-message durations; `allocs/op` and `B/op` come from Go benchmark reporting; ACK latency and maximum active runner calls are reported separately. These test-only cases are not production queue telemetry or performance targets.

**Execution checklist:** The linked [baseline task](../tasks/20261127-095337-event-processing-performance-baseline-benchmark.md) tracks phase work and status.
### Phase 2: Add the core pipeline benchmark

**Goal:** Create a repeatable, offline benchmark of the core bridge path with correctness checks for ordering and acknowledgement count.

**Depends on:** Phase 1.

**Covers:** P1.

**Approach:** Implement benchmark fixtures in the bridge package using in-memory messages, a deterministic runner, and controllable ACK delay. Keep measurement code in the benchmark/test layer and avoid production instrumentation.

**Execution task:** The delegated checklist lives in [the benchmark task](../tasks/20261127-095337-event-processing-performance-baseline-benchmark.md); this plan phase does not duplicate its checklist.
### Phase 3: Run and interpret the baseline

**Goal:** Produce a reproducible baseline and identify a specific candidate only when the measurements support it.

**Depends on:** Phase 2.

**Covers:** P1.

**Approach:** Run repeated benchmark samples in a recorded environment. Profile CPU or memory only when the baseline indicates a concrete hotspot. Record results in this plan review and distinguish synthetic evidence from deployment evidence.

**Execution checklist:** The linked [baseline task](../tasks/20261127-095337-event-processing-performance-baseline-benchmark.md) tracks phase work and status.
### Phase 4: Validation

**Goal:** Verify benchmark correctness, coverage, repository gates, and the accuracy of the recorded conclusions.

**Depends on:** Phase 3.

**Covers:** P1.

**Approach:** Validate each benchmark cell below, run the complete local project gate, refresh and lint the context corpus, and record any deferred check without claiming a pass.

**Validation cells:**

1. Payload classes from Phase 1: all observed or explicitly synthetic small, medium, and large cases.
2. Pipeline variants: no runner and one ordered runner, with single and configured multi-routine settings where applicable.
3. ACK variants: immediate and controlled-delay ACK, with acknowledged message count checked.
4. Ordering case: an intentionally slower earlier message must not be emitted after a later message.
5. Document cell: a fresh reader checks whether the plan identifies the scope, assumptions, metrics, and stop conditions; if no fresh context is available, record the check as deferred and name the claim that remains unverified.

**Execution checklist:** The linked [baseline task](../tasks/20261127-095337-event-processing-performance-baseline-benchmark.md) tracks phase work and status.

### Phase 5: Relevant bridge coverage

**Goal:** Reach at least 80% bridge package test coverage through behavior-focused tests for existing runner setup, processing errors and filters, and lifecycle behavior; do not change production code or delivery semantics.

**Depends on:** Phase 4; checklist item c17 is unblocked by the user's authorization.

**Covers:** P1.

**Approach:** Add focused tests in the existing `src/bridge/bridge_test.go` using `testutil.NewAdapter` and small in-memory `connectors.Runner` and `connectors.Source` fakes. Exercise pass-runner initialization, observable processing/ACK/NAK outcomes, and source/runner close behavior. Do not require plugin loading or external services. Stop and report if reaching 80% requires tests without a direct behavior assertion or any production behavior change.

**Verification:** Run `go test -coverprofile=./tmp/bridge.cover ./src/bridge/...`; inspect `go tool cover -func=./tmp/bridge.cover` to confirm at least 80%; run `go test -race ./src/bridge/...`, scoped lint, and the repository gate. Record exact outcomes and any existing repository-wide blockers.
## Dependency graph

Phase 1 -> Phase 2 -> Phase 3 -> Phase 4 (Validation) -> Phase 5 (coverage follow-up)
## Completion criteria

- [x] A reproducible bridge-level benchmark runs offline for every declared case and preserves ordered output and ACK-count checks. <!-- c18 -->
- [x] Results report throughput, latency quantiles, allocations, ACK cost, and the defined test-only in-flight proxy, with workload and environment clearly stated. <!-- c19 -->
- [x] No production performance claim or numeric acceptance threshold is made from synthetic data alone. <!-- c20 -->
- [x] Bridge package coverage reaches at least 80% through behavior-focused tests; scoped tests, race checks, lint, and formatting pass; repository-wide lint/task blockers and their unreached gates are recorded; context reindex and lint pass. Coverage is 94.1%, global lint reports 16 out-of-scope findings, and `task check` stops at lint with 19 findings. <!-- c21 -->
## Review

Verify-step protocol: each finding ends as **CONFIRMED**, **DISPROVED**,
**UNVERIFIED** or **DISCREPANT**, with evidence (command output, file path).
An independent pass validates findings; the author of the phase does not self-approve.

**Final context validation:** `sdt context reindex` completed; `sdt context lint` reported `0 CRITICAL, 0 WARNING, 0 SUGGESTION`. `sdt context resume` confirms Phases 1-3 complete and Phase 4 still open with the 80% coverage target blocked at 68.4%; the plan remains active pending a scope decision.

### Phase 5 coverage follow-up

- **Coverage:** `go test -count=1 -coverprofile=./tmp/bridge.cover ./src/bridge/...` passed at 94.1% of bridge statements, above the 80% target. `go tool cover -func=./tmp/bridge.cover` confirmed the total. The tests cover pass-runner initialization, process/filter decisions and errors, ACK replies/failures, and source/runner close behavior; production code and delivery semantics are unchanged.
- **Scoped validation:** `go test -race -count=1 ./src/bridge/...`, `golangci-lint run ./src/bridge/...`, and `gofmt -d -e -l -s src/bridge/bridge_test.go` passed.
- **Repository gates:** `golangci-lint run ./src/...` reports 16 findings outside `src/bridge` (11 goconst, 2 govet, 3 staticcheck). `task check` fails at lint with 19 findings (14 goconst, 2 govet, 3 staticcheck); subsequent task gates were not reached. `.sdt.yaml` declares no `gate:` list, so `sdt agent gate --record` ran no steps.
- **Historical status note:** The preceding `Final context validation` paragraph records the state before Phase 5 was authorized and is historical.
- **Final context validation:** `sdt context status sync` changed the plan from active to completed; `sdt context reindex` completed and `sdt context lint` reported `0 CRITICAL, 0 WARNING, 0 SUGGESTION`. `sdt context resume` confirmed there is no active plan.
### Phase 3 baseline results

- **Command:** `go test ./src/bridge/... -run '^$' -bench '^BenchmarkEventsBridgePipeline$' -benchmem -count=5 > ./tmp/bridge_baseline.txt 2>&1`. All 18 synthetic cases completed five times with the default one-second benchmark duration. Each timed operation processes a 16-message batch; each repetition separately samples 256 messages for latency and in-flight metrics.
- **Environment:** Go 1.27.4, darwin/arm64, Apple M2, 8 logical CPUs.
- **Table:** each row reports the median of five benchmark repetitions. `B/op` and `allocs/op` exclude preallocated message/payload fixtures and describe one 16-message bridge operation. End-to-end and ACK p50/p95/p99 are nanoseconds from the separate 256-message observation. ACK timings include the configured delay and in-memory adapter call, not external transport cost.

| Payload | Runner | Routines | ACK delay | msg/s | B/op; allocs/op | E2E p50/p95/p99 ns | ACK p50/p95/p99 ns | Active/unacked max |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 256 B | none | na | 0s | 1067716 | 1827; 40 | 1708/4083/7959 | 41/42/84 | 0/4 |
| 256 B | none | na | 1ms | 793 | 1893; 40 | 5031792/5109583/5495250 | 1256958/1272209/1373042 | 0/4 |
| 256 B | noop | 1 | 0s | 841664 | 2348; 46 | 2917/5917/8584 | 41/42/83 | 1/5 |
| 256 B | noop | 1 | 1ms | 783 | 2415; 46 | 6299666/6501375/7849916 | 1259833/1291167/1465542 | 1/5 |
| 256 B | noop | 4 | 0s | 732305 | 3233; 62 | 9542/27083/34042 | 41/42/125 | 1/8 |
| 256 B | noop | 4 | 1ms | 786 | 3306; 62 | 10086542/10409750/10908584 | 1261000/1299042/1384875 | 1/8 |
| 4 KiB | none | na | 0s | 1055917 | 1827; 40 | 1916/4417/9334 | 41/42/83 | 0/4 |
| 4 KiB | none | na | 1ms | 787 | 1908; 40 | 5057125/5180708/5325917 | 1263042/1292125/1370292 | 0/4 |
| 4 KiB | noop | 1 | 0s | 847669 | 2349; 46 | 2708/6042/7833 | 41/42/84 | 1/5 |
| 4 KiB | noop | 1 | 1ms | 788 | 2433; 46 | 6338041/6488625/7138083 | 1264667/1299375/1480375 | 1/5 |
| 4 KiB | noop | 4 | 0s | 727419 | 3233; 62 | 10792/16458/17958 | 41/42/84 | 1/8 |
| 4 KiB | noop | 4 | 1ms | 784 | 3324; 62 | 10135500/10369916/10703042 | 1264625/1302042/1385666 | 1/8 |
| 64 KiB | none | na | 0s | 1056532 | 1829; 40 | 1625/3958/5750 | 41/42/83 | 0/4 |
| 64 KiB | none | na | 1ms | 786 | 1908; 40 | 5065625/5159042/5452375 | 1265083/1293292/1345375 | 0/4 |
| 64 KiB | noop | 1 | 0s | 827612 | 2350; 46 | 2875/6500/9042 | 41/42/84 | 1/5 |
| 64 KiB | noop | 1 | 1ms | 785 | 2435; 46 | 6334750/6433834/6620583 | 1264500/1284250/1356959 | 1/5 |
| 64 KiB | noop | 4 | 0s | 721576 | 3236; 62 | 11917/24667/34667 | 41/42/167 | 1/8 |
| 64 KiB | noop | 4 | 1ms | 786 | 3326; 62 | 10134375/10307291/12342542 | 1264125/1295166/1362542 | 1/8 |

**Interpretation:** With zero synthetic ACK delay, median throughput ranged from about 722k to 1.07M messages/s; the no-op runner configured for four routines still observed only one active `Process` call, so these results do not demonstrate useful runner parallelism. With a 1 ms synthetic ACK delay, throughput was 783-793 messages/s across all payload/runner cases and ACK p95 was about 1.27-1.30 ms; this is consistent with the deliberately sequential stub ACK path, not evidence about a deployment transport. The unacknowledged-message maximum counts from first send attempt through ACK completion and may include a blocked source send; it is not an active-runner count. No CPU or memory profile was warranted by this synthetic matrix, and no production threshold or semantic change is recommended.

**Next experiment:** request representative payload distribution, runner work, and source ACK measurements. If routine-count scaling remains a question, use a separately authorized controlled-work or representative-runner experiment; preserve ordered output and sequential ACK meanwhile.

**Validation:** `go test -count=1 ./src/bridge/...`, `go test -race ./src/bridge/...`, `go test ... -benchtime=3x -count=1`, `golangci-lint run ./src/bridge/...`, and `gofmt -d -e -l -s src/bridge/bridge_bench_test.go` passed. Bridge package coverage remains 68.4%, below the plan's 80% target; no unrelated coverage-only tests were added. `golangci-lint run ./src/...` failed with 16 findings outside the changed package; `task check` failed at its repository-wide lint step with 19 findings (14 goconst, 2 govet, 3 staticcheck), all outside the benchmark file. Later Taskfile checks were not reached. A cold-reader review remains deferred; these synthetic results must not be presented as production evidence.

### Findings

- [x] Measurement contract records a synthetic-only matrix, explicit metrics, and no production target because workload evidence was not supplied. — CONFIRMED <!-- c22 -->
- [x] PostgreSQL Process supplies one record per InsertRecord call, and InsertRecord only chunks that supplied slice; no cross-call batching is present (src/connectors/pgsql/pgsqlrunner.go:201-211; src/connectors/pgsql/connect/insert.go:34-43). — CONFIRMED <!-- c23 -->
- [x] Runner.Process has no context parameter; inspected PostgreSQL, plugin, and WASM calls use contexts rooted at Background, so they do not inherit bridge cancellation (src/connectors/runner.go:10-13; src/connectors/pgsql/pgsqlrunner.go:171-172; src/connectors/plugin/pluginrunner.go:66-68; src/connectors/wasm/wasmrunner.go:312-315). — CONFIRMED <!-- c24 -->

### Gate

2026-11-27T10:56:04Z (sdt agent gate) — excluded
Schema: 1; revision: be46db29a476301b14711739d6dc1ec9dba487f9; dirty: true; config SHA-256: d5eef86de366041891b03cabdd0e400478ef99549e5d7f0929a696eda6774adc
