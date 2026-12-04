---
kind: analysis
uid: 01a21db5-71c0-786e-8fb6-927b5357f25f
title: Plugin source ACK/NAK propagation
summary: Accepted unary ACK/NAK contract for the two in-tree plugin servers; external plugin upgrades remain a deployment prerequisite outside this plan.
context: Follow-up selected from the utility and architecture analysis; the user authorized a protocol break, plugin migration, ReplyData when Source.Reply is enabled, and no follow-up NAK after ACK errors across all sources.
objective: plugin-message-ack-nak
categories:
  - improvement
status: completed
created: 2026-11-27T15:52:40Z
updated: 2026-11-27T19:31:40Z
project: events-bridge
links:
  - analysis/20261127-065315-event-service-utility-and-architecture
  - analysis/20261127-065214-generalized-event-service-review
  - analysis/20261127-065315-event-processing-performance-review

sources:
  - analysis/20261127-065315-event-service-utility-and-architecture.md
  - analysis/20261127-065315-event-processing-performance-review.md
  - analysis/20261127-065214-generalized-event-service-review.md
verified_against: src/connectors/plugin/proto/plugin.proto; src/connectors/plugin/manager/message.go; src/connectors/plugin/manager/source.go; src/connectors/plugin/bootstrap/bootstrap.go; src/bridge/bridge.go; src/message/message.go; testers/runners/plugin/plugin.go; src/connectors/plugin/testassets/testplugin.go
verified_at: 2026-11-27T16:04:42Z

todos:
  - plugin-message-ack-nak
plans_ids:
  - 01a21dc7-9415-7f4f-b105-122a10d2e4fb
---
## Problem statement

The plugin manager exposes source messages as `message.SourceMessage`, but its plugin-backed `Ack` and `Nak` methods are no-ops. The bridge therefore cannot settle a plugin source message after runner success or failure. In addition, the bridge currently responds to a failed final ACK by invoking `HandleError`, which attempts NAK on that same message; this conflicts with the user's decision to treat an ACK result as uncertain and not issue a second disposition.

Expected outcome: an implementation change (`improvement`); create a plan only after the user accepts a wire-contract option. No code change is authorized by this analysis alone.

## Current state

- The plugin protocol's `Source` RPC is server-streaming and emits `PluginMessage` values containing a byte `uuid`, metadata, and data. There are no ACK/NAK RPCs in [plugin.proto](../../src/connectors/plugin/proto/plugin.proto).
- The plugin manager wraps each streamed value in [manager/message.go](../../src/connectors/plugin/manager/message.go). `PluginMessage.GetID` exposes its UUID, but `Ack` and `Nak` both return nil without contacting the plugin.
- The plugin helper's [bootstrap.go](../../src/connectors/plugin/bootstrap/bootstrap.go) exposes a source stream callback, but no source-message settlement callback. The checked-in test plugin emits random UUIDs and does not exercise redelivery or ACK/NAK.
- The core [RunnerMessage.AckSource](../../src/message/message.go) calls the original source message with nil reply data when `Source.Reply` is false. When true, it sends the final data and merged metadata in `ReplyData`.
- [bridge.go](../../src/bridge/bridge.go) processes final acknowledgements serially. If `AckSource` returns an error, `ackSource` routes it through `HandleError`, which logs and calls `Nak` on the same message.
- Plugin configuration has a timeout setting and the manager stores the resolved duration, but no deadline use was found in the inspected manager RPC paths. A new settlement RPC needs an explicit bounded-call policy rather than assuming a deadline is already applied.

## Constraints

- The user accepts a breaking plugin-protocol change and migration of all plugin implementations in the repository.
- ACK carries `ReplyData` exactly when `Source.Reply` is enabled; otherwise it carries no reply payload.
- Any final source ACK failure is logged and processing continues without a follow-up NAK. The user explicitly chose this behavior for all source connectors, not only plugins.
- NAK on a runner or processing failure remains unchanged; the no-follow-up-NAK rule applies only after an ACK attempt fails.
- **Migration scope:** The implementation plan covers the two plugin servers in this checkout. External plugin repositories are out of scope and must be migrated before deploying the new protocol. Decider: user.
## Assumptions & Unknowns

- The current protocol does not define whether a source UUID remains stable across redelivery. The accepted contract requires a unique UUID per logical message, reused on redelivery; repeating the same disposition is idempotent, while a conflicting disposition returns an error. The checked-in test plugins generate IDs for emitted messages but do not exercise redelivery.
- A timed-out RPC cannot establish whether the plugin applied the disposition. The accepted behavior treats the result as uncertain, surfaces the error, and does not send the opposite disposition; connector-specific redelivery or in-flight expiry remains outside the bridge's knowledge.
- The plugin manager stores a resolved timeout but the inspected manager RPC paths do not apply deadlines. The accepted contract applies the configured timeout to new settlement RPCs and adds no automatic retries.
## Non-goals

- Periodic plugin status checks, startup readiness, restart policy, and runner cancellation are separate follow-ups. The status-check decisions are recorded in the utility analysis and will be handled as a distinct analysis.
- Changing delivery ordering or ACK concurrency; this analysis preserves the existing serial final-ACK stage.
- Defining connector-specific redelivery guarantees beyond the plugin settlement protocol.

## Investigation

- Read `plugin.proto` and the generated gRPC service surface → `PluginService` defines `Status`, `Shutdown`, server-streaming `Source`, `Runner`, and `Target`, but no settlement methods.
- Trace `Plugin.Source` to `PluginMessage` → streamed protobuf messages are wrapped and retain their UUID; no callback currently connects the wrapper to the plugin client.
- Read `PluginMessage.Ack/Nak` → both are no-ops, so the existing connector contract silently drops both outcomes.
- Trace `RunnerMessage.AckSource` → `Source.Reply` controls whether transformed data and merged metadata are passed back to the original message.
- Trace `bridge.ackSource` and `HandleError` → an ACK error currently leads to NAK on the same message. The selected global policy requires changing this final-ACK error branch to log and continue directly, while preserving NAK handling for processing errors.
- Inspect plugin bootstrap and test assets → the plugin server helper and test source will need settlement handlers and tests; protocol code and generated gRPC files must be kept in sync.
- Search context prior art, including the affected artifacts (`plugin.proto`, `PluginMessage`, `ackSource`, and bootstrap) → retained the utility analysis, generalized-service review, and performance review as context. Discarded the source-ingestion instruction, baseline benchmark plan/task, change log, and onboarding briefing because they do not decide the settlement protocol.
- Search across the repository → found two in-tree plugin servers, `testers/runners/plugin/plugin.go` and `src/connectors/plugin/testassets/testplugin.go`; both use the shared bootstrap API. No external plugin repositories are present in this checkout.

## Behaviour decisions

- **Reply payload:** when `Source.Reply` is true, the final ACK carries the processed message data and merged metadata; when false, the ACK carries only the source message ID. Decider: user.
- **Uncertain ACK:** after any source ACK error, including a transport timeout, log the failure and continue without NAK. Example: if a plugin may have applied an ACK but its reply is lost, the bridge must not send NAK for that message. Decider: user; applies to all source connectors.
- **Processing failure:** a failure before final ACK continues to NAK the source message. Example: a runner error still follows the existing error path. Decider: preserve current behavior; this is not an ACK-failure fallback.
- **Compatibility:** protocol changes may break existing plugin implementations; migrate all plugins. Decider: user.

## Options considered

### Option A: Add unary ACK and NAK RPCs keyed by source UUID

- **Description:** Add explicit unary ACK and NAK methods to `PluginService`. Each request carries the source UUID; ACK additionally carries optional reply data (data and metadata) only when enabled. Empty successful responses plus gRPC status errors represent the result. Add matching callbacks to the plugin bootstrap API so the plugin's source connector can settle its own message. Apply the configured plugin timeout as the RPC deadline, make repeated same-disposition requests idempotent, and do not add automatic retries in this change. On an ACK error, the bridge logs and continues without NAK for every source type.
- **Pros:** Preserves the existing server-streaming source shape, gives each outcome a direct response/error, correlates with the existing UUID, and is the smallest change to the protocol and plugin lifecycle.
- **Cons:** Adds a separate RPC for each settled message; plugin authors must implement and test the new callbacks. A timeout remains indeterminate, and connector-specific redelivery behavior may leave a message in flight.
- **Effort/risk:** Low to medium; update the proto and generated stubs, manager wrapper, bootstrap surface, in-repository plugins, and bridge ACK error branch; validate both success and failure paths.
- **Outcome:** **Accepted (user, 2026-11-27).**
### Option B: Convert `Source` to a bidirectional stream

- **Description:** Replace the server-streaming source with a bidirectional stream; the plugin emits messages and the host sends correlated ACK/NAK outcomes (and optional reply data) on the same stream.
- **Pros:** Keeps message delivery and settlement on one connection and may support future stream-level flow control.
- **Cons:** Changes the existing streaming contract more deeply; requires concurrent send/receive coordination, UUID-to-in-flight bookkeeping, and explicit reconnection and stream-failure semantics. It is broader than necessary to restore the missing settlement calls.
- **Effort/risk:** Medium to high; greater lifecycle and failure-state surface than unary calls.
- **Outcome:** **Rejected (user selected Option A on 2026-11-27).**
## Objectives

- [x] O1 Deliver end-to-end plugin source ACK/NAK propagation with UUID correlation, optional reply payload, and the agreed no-follow-up-NAK behavior on ACK failure. <!-- c1 -->
## Evidence / sources

- [Plugin protocol](../../src/connectors/plugin/proto/plugin.proto), [plugin message wrapper](../../src/connectors/plugin/manager/message.go), [plugin source manager](../../src/connectors/plugin/manager/source.go), and [plugin bootstrap](../../src/connectors/plugin/bootstrap/bootstrap.go).
- [Bridge ACK path](../../src/bridge/bridge.go) and [core message contract](../../src/message/message.go).
- Prior work: [utility and architecture analysis](20261127-065315-event-service-utility-and-architecture.md), [performance review](20261127-065315-event-processing-performance-review.md), and [generalized service review](20261127-065214-generalized-event-service-review.md).

## Risks and unknowns

- The global ACK-error policy can leave messages unacknowledged until a source-specific timeout or redelivery; the bridge cannot standardize those behaviors without changing connector contracts.
- A plugin may apply an ACK/NAK and lose the RPC response. UUID idempotency is necessary to make duplicate same-disposition calls safe, but the current plugin contract does not state it.
- External plugin implementations are not in this checkout; their migration remains a release prerequisite and is outside this plan.
## Design decisions

- **Transport:** Use separate unary ACK and NAK RPCs keyed by the existing source UUID. ACK carries optional reply data only when `Source.Reply` is enabled; successful RPC responses are empty and failures are surfaced as gRPC errors.
- **Plugin API:** Extend the shared bootstrap API with source ACK/NAK handlers and migrate both in-tree plugin servers; external plugin implementations must migrate before deployment with the new host.
- **Idempotency:** Repeating the same disposition for the same UUID is successful; an opposite disposition for an already-settled UUID returns an error.
- **Timeout and retry:** Apply the existing configured plugin timeout as the per-RPC deadline and add no automatic retries. If final ACK fails or times out, log and continue without NAK for every source type; processing failures continue to NAK.
