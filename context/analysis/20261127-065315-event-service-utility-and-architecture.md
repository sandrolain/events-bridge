---
kind: analysis
uid: 01a21b90-a9cd-7024-8663-5e6f7c9cd444
title: Event-service utility and architecture
summary: Information-only assessment of the service pipeline, plugin model, missing capabilities, and the simplest useful general-purpose scope.
context: Sibling analysis of utility and architecture within the generalized-event-service review.
objective: generalized-event-service
categories:
  - research
status: active
created: 2026-11-27T05:53:15Z
updated: 2026-11-29T19:11:13Z
project: events-bridge
links:
  - analysis/20261127-065214-generalized-event-service-review.md
  - analysis/20261127-153401-configuration-test-fixture-correction

sources:
  - analysis/20261127-065214-generalized-event-service-review.md
---
## Problem statement
The user wants to know whether Events Bridge is useful and complete as a generalized event service, what is missing or unnecessary, and which architectural direction would improve it. This is an information-only `research` analysis; no implementation or plan is authorized by this document.

## Current state

- The runtime configuration contains one required `Source` and an ordered slice of zero or more `Runners`; source and runner plugin options are represented as `map[string]any` ([models.go](../../src/config/models.go#L15-L18)). Configuration supports YAML/JSON, file or inline content, environment overrides, and three config-related CLI options ([config.go](../../src/config/config.go#L20-L45), [config.go](../../src/config/config.go#L72-L115)).
- The bridge loads source and runner constructors from Go plugins, evaluates per-runner `IfExpr`/`FilterExpr`, and sends the stream through configured runners ([bridge.go](../../src/bridge/bridge.go#L100-L117), [bridge.go](../../src/bridge/bridge.go#L121-L169), [goplugin.go](../../src/utils/goplugin.go#L14-L67)).
- The README lists a broad connector set. The destination is represented by a final runner in the current core model; the code defines `Source` and `Runner`, not a separate `Target` interface ([README.md](../../README.md#L230-L252), [source.go](../../src/connectors/source.go#L10-L13), [runner.go](../../src/connectors/runner.go#L10-L13)).
- Connector-specific options are decoded into plugin config structs with weakly typed input, defaults, and validation; the loader does not itself expose a plugin manifest or config schema ([goplugin.go](../../src/utils/goplugin.go#L69-L99)).

## Assumptions & Unknowns

- **Medium confidence:** “Generalized” means a dependable integration service for connecting event sources and destinations, not a workflow engine or durable broker. The repository describes a source-to-runner pipeline, but no user personas or required topologies are specified.
- **High confidence:** no production workload, throughput target, latency objective, retention requirement, ordering contract, or delivery guarantee was provided. Therefore feature and performance priorities below are conditional, not acceptance criteria.
- **Medium confidence:** one configured source and a linear runner chain are sufficient for the initial product. This must be revisited only if concrete deployments require simultaneous independent pipelines, fan-out, or joins.

## Non-goals

No code changes, exhaustive connector-by-connector audit, security audit, dependency selection, or commitment to an implementation architecture. The connector survey sampled representative modules only.

## Investigation

- **Useful core already exists:** the source/runner contracts, YAML/JSON configuration, plugin loading, per-runner conditions and filters, message metadata/data handling, and ACK/NAK propagation provide a flexible integration baseline.
- **The main gap is contract discoverability, not connector count.** Generic plugin options are validated only after loading a compiled plugin. A machine-readable connector manifest/config schema, capability list, and offline `config validate`/explain command would make configuration easier to author and diagnose without making every connector share identical options.
- **Delivery behavior is connector-specific.** The connector survey found differing publish, batching, timeout, and cancellation behavior. Keep protocol-specific guarantees explicit; standardize only core invariants such as lifecycle, message identity, cancellation, and how failures are surfaced.
- **Operational visibility is not apparent in the inspected core path.** `main` and `bridge` use structured logging, but the reviewed entry points do not expose service-level health, queue-depth, or stage-latency metrics. Verify the full deployment surface before treating this as a confirmed project-wide absence.
- **The backlog is not a reliable source of current capability.** `todo.md` says the main loop is incomplete, contradicted by `main.go` loading config, constructing the bridge, running it, and shutting down gracefully ([todo.md](../../todo.md#L13), [main.go](../../src/main.go#L16-L49)). The connector survey also found the TODO entries for Kafka and Redis source/target support, and gRPC source support, stale; plugin gRPC methods and plugin-message ACK/NAK stubs remain reported as unimplemented. File source/target support remains undetermined. Reconcile this backlog before planning from it.
- **There is a test-fixture migration smell.** The config test uses legacy singular `runner` and `target` keys and only checks runner options if a runner happens to decode ([config_test.go](../../src/config/config_test.go#L95-L134)). The current config model has `runners`, so this test may pass without asserting the intended legacy-to-current behavior. Review the fixture and assert the current contract explicitly.

## Options considered

### Option A: Generalize the existing linear service incrementally

- **Description:** Keep one source, an ordered runner chain, and the final-runner destination model. Improve plugin self-description/schema validation, document per-connector delivery guarantees, add service-level operational visibility, and clean stale docs/tests.
- **Pros:** Preserves the working core and connector investment; makes the present service easier to deploy and extend; avoids premature workflow-engine complexity.
- **Cons:** Does not directly support multiple independent sources, fan-out branches, joins, or cross-pipeline state.
- **Effort/risk:** Low to medium; schema/manifest and delivery-contract changes need compatibility care.
- **Outcome:** **Proposed** as the default direction, pending the user's acceptance and actual deployment needs.

### Option B: Build a multi-pipeline graph runtime

- **Description:** Add named pipelines with multiple sources/destinations, routing/fan-out, and explicit graph edges.
- **Pros:** Fits deployments that genuinely need several independent flows or branching within one service.
- **Cons:** Expands configuration, lifecycle, backpressure, ordering, partial failure, and ACK semantics; increases the testing and operational surface substantially.
- **Effort/risk:** High; could turn a small integration bridge into a workflow engine.
- **Outcome:** **Proposed** only if a concrete use case cannot be expressed as separate existing instances and linear chains; no evidence currently justifies making it the default.

## Evidence / sources

- [Onboarding briefing](../briefing/onboarding.md) — current project map and re-derivation commands.
- [README.md](../../README.md), [config models](../../src/config/models.go), [configuration loader](../../src/config/config.go), [bridge](../../src/bridge/bridge.go), and [plugin loader](../../src/utils/goplugin.go).
- [TODO.md](../../todo.md), [config tests](../../src/config/config_test.go), and the connector survey recorded in the umbrella analysis.

## Risks and unknowns

- No workload or deployment examples were supplied; a future decision about graph support, retries, replay, or multiple inputs must start from a real scenario and its delivery guarantees.
- Connector survey findings are representative, not exhaustive. Do not infer universal behavior from one connector.
- The Go plugin distribution model is flexible but ties connector deployment to compiled artifacts and compatible build environments; portability requirements need explicit confirmation before replacing it.
## User direction (2026-11-27)

- **Scope and timing:** The user selected configuration-fixture tests, plugin ACK/NAK, plugin liveness, runner cancellation, connector contracts, configuration schema/validation, operational observability, and assessing file-connector need. These are candidates for later triage, not ranked priorities or authorization to implement now; defer was also selected.
- **Plugin ACK/NAK:** The user accepts a breaking protocol change and migration of all plugins. ACK includes `ReplyData` when `Source.Reply` is active. If any source ACK fails or is indeterminate, log the error and continue without a follow-up NAK; this policy applies to all source connectors. The user accepted unary ACK/NAK RPCs keyed by UUID, same-disposition idempotency, the configured timeout as the deadline, and no automatic retries. External plugin repositories are not present in this checkout; see the [focused ACK/NAK analysis](20261127-165240-plugin-source-ack-nak-propagation.md).
- **Plugin liveness:** At startup, retain retry and READY gating. During periodic checks, log errors or non-READY status and continue; do not stop or restart the service for these periodic failures.
- **Runner cancellation:** The user accepts a breaking `Runner.Process` context API change and migration of all runners. Exact propagation and deadline/timeout behavior remain to be designed.
- **Workload:** No deployment scenario, volume, ordering or delivery guarantees, or operational target was supplied. Performance thresholds and feature priorities remain conditional.

## User direction update (2026-11-29)

Runner cancellation is now selected for implementation from the previously deferred candidates. Its design and validation are tracked in [the runner cancellation plan](../plan/20261129-110221-runner-cancellation-propagation.md); the other candidates remain unranked and deferred.

Plugin liveness is now selected for implementation. Preserve startup retry and READY gating; periodic RPC errors and non-READY status must be logged while the service continues without automatic stop or restart. The implementation scope and safeguards are recorded in the [focused plugin liveness analysis](20261129-200929-plugin-liveness-checks.md).
