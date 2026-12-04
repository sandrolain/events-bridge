---
kind: questions
uid: 01a22227-42e9-7418-ada4-cdd782a60627
summary: The user selected inbound responder semantics for NATS request mode, including success, failure, and one-way handling.
context: The NATS request-mode reply-contract analysis found a mismatch; the user has now selected the behavior contract for implementation.
status: resolved
created: 2026-11-28T12:35:28Z
updated: 2026-11-29T14:52:36Z
project: events-bridge
links: [analysis/20261128-133356-nats-request-mode-reply-contract]

sources: [analysis/20261128-133356-nats-request-mode-reply-contract.md]
deferred_reason: ""
---
## Open questions

- [x] Q1: What is the intended behavior of NATS source `mode: request`? — answered by the user; the selected contract is recorded below. <!-- c1 -->

### Q1: NATS request-mode contract

- **Status**: answered
- **Raised**: 2026-11-28 by the user
- **Confidence without an answer**: low
- **Blocks**: any behavior-changing plan or implementation for NATS request mode
- **Context**: the source comment describes an outbound request, while the implementation receives messages from the configured subject and attempts to reply through a temporary inbox.
- **Impact if unanswered**: an implementation could establish the wrong request direction and response lifecycle.
- **Options**:
  1. Inbound responder — process an incoming request and reply to its original NATS `Reply` subject.
  2. Outbound requester — issue a request to a service and process its response.
  3. Keep the contract undecided until a concrete use case is supplied.
- **Suggested default**: no safe default; source/subject flow suggests an inbound responder, while the old mode comment says outbound requester.

**Answer**: The user selected an inbound responder. Request mode subscribes to the configured subject and responds to the original message's NATS `Reply` subject. Messages without a `Reply` subject are processed one-way with no response. On successful processing, send the final runner output only when the bridge's `source.reply` option is enabled. On runner processing failure, send the generic JSON body `{"error":"request processing failed"}` without internal details. Remove the unused `requestTimeout` option.

**Answered by / date**: User / 2026-11-28.
