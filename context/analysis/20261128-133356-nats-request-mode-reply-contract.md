---
kind: analysis
uid: 01a22225-dce8-7072-b440-6f98529f8e6a
title: NATS request-mode reply contract
summary: NATS request mode is an inbound responder; the selected contract defines original-subject replies, one-way input, generic failures, and no unused timeout.
context: Implementation follow-up to the user-selected NATS request-mode responder contract.
objective: source-settlement-hardening
categories:
  - research
status: completed
created: 2026-11-28T12:33:56Z
updated: 2026-11-29T15:04:57Z
project: events-bridge
links: [analysis/20261127-203203-source-runner-settlement-boundaries, plan/20261127-204714-make-source-settlement-bridge-owned, analysis/20261127-165240-plugin-source-ack-nak-propagation, questions/20261128-133528-nats-request-mode-contract, plan/20261129-155244-implement-nats-request-responder-contract]

sources: [analysis/20261127-203203-source-runner-settlement-boundaries.md]
verified_against: src/connectors/nats/natssource.go; src/connectors/nats/natsmessage.go; src/connectors/nats/nats_test.go; src/connectors/nats/nats_integration_test.go; README.md
verified_at: 2026-11-28T12:34:49Z
plans_ids:
  - 01a227cb-4cf9-7c31-9fde-2f33b994eb0f
---
## Prior art

- The [source-settlement analysis](20261127-203203-source-runner-settlement-boundaries.md) records that NATS capabilities vary by mode; this analysis adds the request/reply lifecycle and its contract mismatch.
- The [settlement plan](../plan/20261127-204714-make-source-settlement-bridge-owned.md) implements capability reporting but does not trace this request-mode handler lifecycle.
- The [plugin ACK/NAK analysis](20261127-165240-plugin-source-ack-nak-propagation.md) concerns remote plugin settlement and does not analyze NATS request mode.

## Problem statement

Before implementation, NATS request mode had an unrecorded mismatch between its documented intent and the implemented message flow. The source comment described an outbound request, while the implementation subscribed to the configured subject, received an inbound message, created a separate reply inbox, and later published ACK reply data there. The handler unsubscribed from that inbox when its callback returned, so the original requester could not reliably receive the bridge reply.

## Current state at analysis

- `SourceConfig.Mode` documented request mode as sending a request and waiting for a reply ([natssource.go](../../src/connectors/nats/natssource.go#L36-L43)).
- `Produce` dispatched request mode to `consumeRequest`; that method installed a `Subscribe` or `QueueSubscribe` handler on the configured subject. It did not issue an outbound NATS request ([natssource.go](../../src/connectors/nats/natssource.go#L165-L170), [natssource.go](../../src/connectors/nats/natssource.go#L340-L399)).
- For each inbound message, the handler created a fresh inbox and channel, subscribed to that inbox, deferred `Unsubscribe`, and sent the source message to the bridge. The callback then returned and executed the deferred unsubscribe ([natssource.go](../../src/connectors/nats/natssource.go#L365-L388)).
- `NATSMessage.Ack` published non-nil reply data to the newly created inbox. It did not use the inbound message's `Reply` subject or wait using the configured timeout ([natsmessage.go](../../src/connectors/nats/natsmessage.go#L38-L59)).
- The source reported no ACK, NAK, or reply capability in request mode ([natssource.go](../../src/connectors/nats/natssource.go#L128-L132)); the README recorded the same capability result ([README.md](../../README.md#L240-L252)).
- Existing NATS tests checked request-mode capability/configuration, but no request/reply delivery test existed ([nats_test.go](../../src/connectors/nats/nats_test.go#L22-L54), [nats_test.go](../../src/connectors/nats/nats_test.go#L352-L367), [nats_integration_test.go](../../src/connectors/nats/nats_integration_test.go)).

## Decision and contract

The user selected an inbound responder: request mode consumes messages from the configured subject and replies to the original NATS `Reply` subject.

- A message without `Reply` remains a valid one-way message; process it without sending a response.
- On success, send the final runner output only when the bridge's `source.reply` option is enabled.
- On runner processing failure, return exactly `{"error":"request processing failed"}` when a `Reply` subject exists; do not expose internal error details.
- Remove `requestTimeout`, which does not govern any wait in this inbound responder.
- Treat request-mode ACK/NAK/reply as application-level response operations: ACK returns the final payload, NAK returns the generic error, and Reply indicates the response channel is supported. These do not imply JetStream settlement, durability, or redelivery.
- Preserve payload-only responses; do not introduce NATS reply headers or metadata transport.
## Objectives

- **O1 — Implement the inbound responder lifecycle:** deliver success replies to the original requester's `Reply` subject and remove the temporary inbox and unused timeout.
- **O2 — Preserve the selected outcomes:** gate success replies on `source.reply`, process messages without `Reply` one-way, return the generic error on failure, and report configured request-mode capabilities accurately.
- **O3 — Prove and document the contract:** cover the NATS message flow with an embedded server and update the public capability and mode documentation.

## Assumptions & Unknowns

- The request direction and response behavior are resolved by the user's answer in the linked question record; no contract question remains open.
- Request mode uses core NATS subscriptions, not JetStream. Application-level replies do not create broker ACK/NAK, durability, or redelivery guarantees.
- Reply metadata is not part of this change; responses continue to carry only the final payload.

## Non-goals

- Implement an outbound requester, JetStream request processing, retry/redelivery, or a new broker settlement protocol.
- Add reply metadata/headers or change other NATS source modes.
- Preserve the ineffective `requestTimeout` option or wait for a response inside the source.

## Investigation

- Compared the mode comment, `Produce` dispatch, `consumeRequest`, `NATSMessage.Ack`, capability reporting, README table, and current NATS tests.
- Reviewed the existing embedded NATS server test helper; it can exercise request/reply without a Docker dependency.
- Static evidence identified the probable response-delivery defect. The implementation plan will add a runtime request/reply regression test against the original `Reply` subject.

## Evidence / sources

- [NATS source](../../src/connectors/nats/natssource.go)
- [NATS message settlement](../../src/connectors/nats/natsmessage.go)
- [NATS tests](../../src/connectors/nats/nats_test.go) and [NATS integration tests](../../src/connectors/nats/nats_integration_test.go)
- [README source capability table](../../README.md#L240-L252)
- [Prior source-settlement analysis](20261127-203203-source-runner-settlement-boundaries.md)

## Risks and unknowns

- A request without `Reply` receives no response by design; a caller expecting request/reply must provide that subject.
- A successful request receives no payload response when `source.reply` is disabled, by design; the caller controls its own timeout.
- Core NATS does not provide durable ACK/NAK or redelivery; application reply behavior must not be documented as such.

## Related question

- [NATS request-mode contract](../questions/20261128-133528-nats-request-mode-contract.md) — resolved by the user; this analysis and its implementation plan use the selected inbound responder contract.

> Closed with `--allow-unfinished` (2026-11-29): The user-selected responder contract is implemented and validated; the linked plan is completed, with only the README cold-reader check documented as deferred.
