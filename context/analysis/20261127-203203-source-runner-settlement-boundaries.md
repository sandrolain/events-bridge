---
kind: analysis
uid: 01a21e7e-4e56-71b6-b5e4-2704f78c6991
title: Source and runner ACK/NAK settlement boundaries
summary: Analyzes no-op source settlement and runner settlement authority; records the accepted breaking runner boundary and capability-warning policy.
context: "Follow-up to plugin settlement implementation: the user asked for improvements to ACK/NAK handling across all sources and runners."
objective: source-settlement-hardening
categories:
  - improvement
status: active
created: 2026-11-27T19:32:03Z
updated: 2026-11-27T19:48:13Z
project: events-bridge
links:
  - analysis/20261127-165240-plugin-source-ack-nak-propagation.md
  - analysis/20261127-065315-event-service-utility-and-architecture.md
  - plan/20261127-171228-plugin-source-ack-nak-propagation.md
  - worklog/20261127-200421-closeout-plugin-source-ack-nak-propagation.md
  - plan/20261127-204714-make-source-settlement-bridge-owned.md

sources:
  - analysis/20261127-165240-plugin-source-ack-nak-propagation.md
plans_ids:
  - 01a21e8c-344f-7147-9e6c-1e58f4e9e907
---
## Problem statement

The core bridge exposes source settlement through every `RunnerMessage`, yet connector implementations do not provide uniform ACK/NAK guarantees. Several return nil without performing settlement, while others commit, publish a protocol response, or acknowledge a broker message. The runner API also receives `*message.RunnerMessage`, which delegates `Ack` and `Nak` to the original source, so a runner can settle a message before the bridge completes the pipeline. The user requested an implementation improvement across source and runner boundaries.

Expected outcome: an implementation change (`improvement`) and a derived plan after the public-API compatibility decision is accepted. This is a correctness/contract change, not a performance task.

## Current state

- `message.SourceMessage` requires `Ack(*ReplyData)` and `Nak()`. `message.RunnerMessage` implements that interface and forwards both calls to its original source message.
- `connectors.Runner.Process` accepts the concrete `*message.RunnerMessage`; there is no separate settlement handle or runner-facing read/write-only message type.
- The bridge NAKs processing failures. Final source ACK failures are logged and do not trigger a NAK, per the completed plugin-settlement decision. Filtered messages are ACKed directly without reply data.
- Settlement behavior is connector-specific. Kafka commits on ACK but its NAK is a no-op; Google Pub/Sub calls the message ACK/NAK methods; NATS performs settlement for JetStream messages but not every standard NATS or KV message; MQTT signals its local source handler but does not send an ACK/NAK to the broker.
- Git, MongoDB change streams, PostgreSQL LISTEN/NOTIFY, Redis Pub/Sub, Redis Streams, and NATS KV contain no-op ACK/NAK methods that return nil. Their behavior can look successful to the bridge despite no source settlement.
- CoAP, HTTP, and gRPC use response/status channels; their ACK/NAK is a protocol response, not a general broker redelivery guarantee. Plugin ACK/NAK now crosses unary RPCs, but external plugin semantics still depend on implementation.

## Constraints

- Preserve the accepted bridge rule: processing failures NAK; a failed final ACK is logged and never followed by an opposite NAK.
- Do not claim uniform redelivery, persistence, or broker-level ACK semantics across connectors.
- Do not add a third-party dependency or global automatic settlement retry.
- Preserve the source interface; expose capabilities through an optional provider so external source connectors can migrate independently.
- The user explicitly accepted a breaking runner API change; external Go runner plugins must migrate before release.

## Accepted decisions

### D1: Enforce bridge-owned source settlement now

Rule: `connectors.Runner.Process` receives a settlement-free runner input that exposes the existing data and metadata operations but not `Ack`, `Nak`, or the original source handle. The bridge retains the source envelope and remains the only component that settles the original message.

Concrete example: a runner returns an error; it cannot NAK directly, and the bridge applies the established NAK policy. A runner that finishes successfully likewise cannot ACK early; the bridge applies final settlement after the pipeline.

Decider: user selected the breaking compatibility path on 2026-11-27. No deprecated compatibility path is retained; external runner plugins must be updated and rebuilt.

### D2: Make unsupported settlement observable without changing no-op behavior

Rule: an optional source capability provider reports ACK, NAK, and reply support separately. A capability describes whether the configured source has a meaningful implementation for that operation; it does not promise broker durability, redelivery, or exactly-once behavior. Known unsupported ACK/NAK operations are warned about at source initialization, while their existing no-op behavior is preserved. If `Source.Reply` is enabled but the configured source reports no reply support, warn and continue with current behavior. A source without the optional provider has unknown capabilities; warn and preserve its current behavior.

Decider: user chose warning plus no-op for unsupported ACK/NAK, and warning plus continuation for unsupported reply, on 2026-11-27. Do not add automatic retries or new startup failures.

## Assumptions & Unknowns

- High confidence: settlement capability may vary by configured source mode, notably NATS standard, JetStream, and KV; providers must report the configured mode rather than only a connector name.
- High confidence: ACK support, NAK support, reply support, and redelivery guarantees are distinct. The capability contract must keep them separate and must not imply a delivery guarantee.
- External source plugins that do not implement the optional provider remain capability-unknown and keep legacy behavior with a warning.
- External runner implementations are not available in this repository; migration can be documented but not completed here.

## Non-goals

- Implement connector-specific redelivery, retry queues, dead-lettering, checkpoints, or broker policy changes.
- Add automatic retries after a failed final ACK.
- Migrate external plugin repositories in this change.
- Add metrics or performance benchmarks; no latency or throughput problem was reported.

## Investigation

- `src/message/message.go` → `SourceMessage` includes settlement methods, and `RunnerMessage.Ack/Nak` delegate to the wrapped source.
- `src/connectors/runner.go` → every in-tree runner receives the concrete settlement-capable `RunnerMessage`.
- `src/connectors/source.go` → the source contract can remain stable while an optional provider communicates configured settlement capabilities.
- `src/bridge/bridge.go` → the bridge owns its normal final disposition, but the message API does not enforce that ownership; processing errors call NAK and final ACK errors do not.
- `src/connectors/kafka/kafkamessage.go` → ACK commits the Kafka message; NAK returns nil without a broker action.
- `src/connectors/pubsub/pubsubmessage.go` → ACK/NAK call the Pub/Sub message API.
- `src/connectors/nats/natsmessage.go` → settlement depends on the underlying NATS message mode; KV messages return nil for both methods.
- `src/connectors/mqtt/mqttmessage.go` and `src/connectors/mqtt/mqttsource.go` → ACK/NAK wake the local handler; the handler explicitly does not respond to MQTT with either disposition.
- `src/connectors/git/gitmessage.go`, `src/connectors/mongodb/mongomessage.go`, `src/connectors/pgsql/pgsqlmessage.go`, `src/connectors/redis/redismessage.go`, and `src/connectors/redis/redisstreammessage.go` → no-op settlement methods return nil.
- `sdt context search` and prior-art review found the completed plugin ACK/NAK analysis/plan and the broader architecture analysis; the previous plugin plan handled transport and global ACK-error behavior, not a capability model or runner ownership boundary.

## Options considered

### Option A: Additive capability reporting only

- **Description:** Add an optional capability provider for source messages and mark unsupported ACK, NAK, and reply behavior, while preserving the existing runner API.
- **Pros:** Backward-compatible; makes known no-ops discoverable.
- **Cons:** Does not prevent a runner from settling its source message early.
- **Effort/risk:** Low to medium; capability meaning must not imply redelivery guarantees.
- **Outcome:** **Rejected as a standalone solution**; capability reporting is included in the accepted runner-boundary change.

### Option B: Enforce bridge-owned source settlement now

- **Description:** Split the runner-facing message from the source settlement handle so runners cannot call source ACK/NAK. The bridge alone retains the settlement handle; update in-tree runners and the public runner/plugin contract, and report source settlement capabilities.
- **Pros:** Enforces the ownership invariant and prevents premature or duplicate source dispositions from runner code.
- **Cons:** Changes the runner API and requires migration of external Go runner plugins.
- **Effort/risk:** Medium to high; wider compile-time migration and release coordination.
- **Outcome:** **Accepted** by the user on 2026-11-27; this is the selected implementation path.

### Option C: Stage both changes with a deprecated compatibility path

- **Description:** Add a settlement-free runner input while retaining the legacy settlement-capable runner contract until a future breaking release.
- **Pros:** Avoids an immediate forced migration for every external runner.
- **Cons:** The legacy path remains capable of early settlement and maintaining two contracts adds complexity.
- **Effort/risk:** Medium; requires a deprecation and removal policy.
- **Outcome:** **Rejected**; it does not enforce the accepted ownership boundary now.

## Objectives

- [ ] O1 Make source ACK/NAK/reply capabilities explicit and warn on known unsupported operations without claiming redelivery guarantees. <!-- c1 -->
- [ ] O2 Ensure runner execution cannot settle its original source message before the bridge disposition, using the user-approved breaking API change. <!-- c2 -->

## Evidence / sources

- `src/message/message.go`, `src/connectors/source.go`, and `src/connectors/runner.go` — source and runner contracts.
- `src/bridge/bridge.go` — bridge processing, error NAK, filtering ACK, and final ACK behavior.
- Connector implementations: Kafka, Pub/Sub, NATS, MQTT, Git, MongoDB, PostgreSQL, Redis Pub/Sub, and Redis Streams.
- Completed plugin settlement analysis: `analysis/20261127-165240-plugin-source-ack-nak-propagation.md`.
- Completed plugin settlement plan and closeout: `plan/20261127-171228-plugin-source-ack-nak-propagation.md` and `worklog/20261127-200421-closeout-plugin-source-ack-nak-propagation.md`.
- Related architecture analysis: `analysis/20261127-065315-event-service-utility-and-architecture.md`.

## Risks and unknowns

- A single capability bit must not be interpreted as a durable delivery or redelivery guarantee; documentation and tests must preserve the distinction.
- A breaking runner input contract affects external plugin authors even if every in-tree runner migrates successfully.
- Sources without the optional provider remain unknown; warnings cannot establish their actual settlement behavior.
- Source reply support may depend on connector mode; each built-in provider must report its configured mode accurately.

## Plans

1. [make-source-settlement-bridge-owned](../plan/20261127-204714-make-source-settlement-bridge-owned.md) — implements O1 and O2: explicit source capability warnings and a breaking settlement-free runner input.
