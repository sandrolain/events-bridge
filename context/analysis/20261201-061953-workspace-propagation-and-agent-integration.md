---
kind: analysis
uid: 01a2300b-8cd2-7a8f-9412-f20994f4d012
title: Workspace propagation and agent integration
summary: Audits filesystem-apis against main and proposes an attempt-scoped workspace with explicit artifact handoff and a constrained agent pilot.
objective: workspace-and-agent-integration
categories:
  - research
status: active
created: 2026-12-01T05:19:53Z
updated: 2026-12-01T05:39:20Z
project: events-bridge
links:
  - analysis/20261127-203203-source-runner-settlement-boundaries.md
  - plan/20261129-110221-runner-cancellation-propagation.md

sources:
  - analysis/20261127-203203-source-runner-settlement-boundaries.md
  - plan/20261129-110221-runner-cancellation-propagation.md
verified_against: main b5f31c8 and origin/filesystem-apis bad9f55 (local refs)
verified_at: 2026-12-01T05:20:46Z
plans_ids:
  - 01a2301d-f754-7d06-b1fe-1ca7974ba503
---
## Problem statement

Research, information only. Review the filesystem propagation and agent integration advice in [Claude's notes](../tmp/consigli-claude.md) against `main` and the local tracking ref for `filesystem-apis`. Determine which guarantees a first implementation would need and where source behavior changes would require separate decisions.

## Current state

- `main` at `b5f31c8` passes the bridge context to `Process(context.Context, *message.RunnerInput)`. Runners can mutate data and metadata. The bridge owns source settlement and a failed final ACK is logged without sending a NAK. Keep the existing settlement boundary.
- The cancellation relay can exit after receiving a message and before forwarding it. An ACK/NAK hook alone misses that path. The current final ACK also goes through `AckSource`, which calls the original message directly. See [bridge](../../src/bridge/bridge.go) and [message](../../src/message/message.go).
- Native Go plugins share the runner API. The managed gRPC plugin message has an ID, metadata and data. A local workspace handle has meaning only within the runtime that owns it. A reference can travel in a documented event envelope or via explicit transport support. Check each connector's round trip before claiming propagation across services. See [runner interface](../../src/connectors/runner.go) and [plugin protocol](../../src/connectors/plugin/proto/plugin.proto).
- `min(cfg.Routines, 1)` caps worker count at one. Fixing worker count and changing output order are separate choices. Ordered emission can still delay a completed delivery behind a slower one when execution becomes concurrent. See [bridge](../../src/bridge/bridge.go).

## Investigation

| Claim | Finding |
| --- | --- |
| The branch can be merged with build-file conflicts only | Local tracking ref `bad9f55` has 13 unique commits against 19 on main. Read-only three-way simulation emitted textual conflict markers in `.tool-versions`, `go.mod`, `go.sum`, `src/bridge/bridge.go` and `src/message/message.go`. Docker, Format and FastCGI also use the old runner signature. A clean textual merge would still leave API migration and behavior checks. |
| File changes flow through the Docker runner | It copies the input into a runner-owned directory and deletes that directory when the step ends. Artifact writes target the message filesystem, which is read-only for HTTP multipart and for sources exposing a virtual data file. Failures are warnings. `GetFilesystem` also falls back to the original message even when a previous runner changed the data. Treat current data, attached input files and produced artifacts as distinct values. |
| Docker execution and output work as configured | The branch sets `NanoCPUs` from a value scaled by 100,000 instead of 1,000,000,000 per CPU. Log capture copies the raw multiplexed stream. Artifact capture stores the Docker tar stream, optionally gzipped, under names that can imply a plain file. Removal uses the job context, so after timeout removal may fail. Example keys such as `cap_drop` and `network_mode` do not match the connector tags and the decoder does not enable unused-key errors. |
| The filesystem wrapper is a confinement boundary | `BasePathFS` joins paths without enforcing containment. `CopyToOS` opens file entries through the adapter and `OSFS` follows symlinks. The branch copies the root of the Git worktree with no explicit `.git` exclusion. The Git adapter's link behavior was not runtime tested. `os.Root` confines supported Go path operations, subject to its platform and mount limits. Execution needs its own isolation. |
| MemMapFS reliably exposes nested output | `MkdirAll` calls `filepath.SplitList`, which splits a PATH-style list, so an implicit `/a/b` directory may be created without `/a`. `ReadDir("/")` lists direct children and `CopyToOS` walks those entries. This explains the missing nested output from static inspection. |
| Git emits changed files and ties them to a checkout | Both refs use `Commit.Files()`, a tree listing. With a zero checkpoint the loop walks available history. The branch fetches the remote ref and attaches the existing worktree, which can still be on the initial checkout. `main` advances the in-memory `lastHash` before collection and emission, while `GitMessage.Ack` and `Nak` are no-ops. ACK-aware retries would change the source contract. |

## Assumptions & Unknowns

- High confidence: the first useful scope can be evaluated within one bridge process using a configured Git repository and read-only input identified by a commit. The user asked for analysis, so this scope is proposed.
- Medium confidence: a patch plus outcome metadata is adequate for an initial agent use case. Binary output, large trees and cross-service consumers may require a separate artifact store and retention contract.
- Production job length, delivery policy and required concurrency are unknown. This analysis sets no `AckWait`, retry budget, resource limit or concurrency default.

## Non-goals

Select an agent SDK or artifact store, change HTTP and Git delivery semantics, add global retries or change pipeline ordering. Format and FastCGI can be assessed independently once the file contract exists.

## Proposed contract

Use two lifetimes. An immutable input reference identifies source content across deliveries. A private writable workspace belongs to one processing attempt and exists only after a consuming stage materializes it. For Git, use a configured repository identifier and full commit ID. A base commit can describe the comparison, and a branch can identify what to monitor. Publishing a branch name alone leaves downstream consumers without a fixed snapshot. Start with one resolver and avoid an open-ended URI scheme. Keep credentials and resolver policy in configuration.

`configured repo + commit → private workspace → runner(s) → validated patch or artifact → bridge settlement and cleanup`

The runner-facing API can expose a controlled workspace capability through `RunnerInput`. The bridge owns cleanup. Acquire the workspace only after the bridge accepts the message. Register release at acquisition and make it safe to call once per terminal outcome, including filter, error, cancellation and ACK failure. Finish producing any durable output and stop its writers before removing the files. Use a separate bounded cleanup context for external resources and reconcile orphaned managed directories or containers after a crash. A source that accepts uploaded files before bridge admission needs its own staging lifetime and an explicit ownership transfer.

Define file handoff separately from data projection. A stage may transform the event data without changing input files. Export only explicitly selected paths or a patch, record a digest for persisted bytes, and fail the processing attempt if a required export fails. Verify same-attempt visibility across two stages, isolation across attempts, cleanup after cancellation, and a fresh workspace on redelivery. A local bind mount assumes that the Docker daemon sees the same host paths. Make that a deployment constraint of any bind-mount prototype.

## Delivery and retry implications

- **JetStream.** Start by checking the configured consumer's delivery and deadline policy. If long work needs `InProgress`, the bridge or source should maintain it from delivery to terminal settlement, including queueing and export, with a bounded lifetime. It extends an ACK deadline and cannot prevent every duplicate. Use a stable job identity scoped to the pipeline and input, such as a transport identity when available plus repository/revision and operation identity as appropriate. The NATS connector currently reads an optional `Nats-Msg-Id` header. Protect publication with deduplication at the destination or a persisted result key so a retry after publication and before ACK does not repeat the side effect.
- **HTTP.** The current five-second default applies while waiting for the pipeline outcome, after enqueueing. The message holds the request context. An asynchronous route must copy the needed request data into an owned envelope and respond after acceptance into a durable queue if it promises durable acceptance. Define separate result lookup or publication. HTTP timeout alone does not establish that the job stopped.
- **Git.** Define first observation, fast-forward updates and rewritten history before changing the event format. For a snapshot event, compare explicitly selected base and head trees and materialize the exact head. For a retryable source, distinguish observed, pending and accepted revisions. Specify what a retry and restart do before moving the checkpoint to ACK. Handle the case where a revision has no relevant changes and emits no job.

## Options considered

### A. Workspace first, then one isolated agent pilot

Implement the file lifetime using a deterministic fixture with two stages. After that proves input identity, output handoff and cleanup, evaluate one headless agent on a configured repository, with patch review before publication. Use a restricted execution profile with an explicit environment, scoped model access, network and resource limits, and no deployment credentials or Docker socket in the job. The current CLI runner's per-message path buffers stdout and stderr and expects decodable stdout, so validate the agent adapter's output framing, limits and process termination before using it. Apply the same isolation to verification that executes repository code. ACP becomes relevant when a second backend or a concrete need for interactive sessions, progress and cancellation justifies it.

- **Outcome:** accepted (user, 2026-12-01). Choice B in the conversation approves a first release with a local workspace and one isolated agent pilot. The pilot takes a configured repository and produces a patch for review.

### B. Merge the filesystem branch and repair it in place

This would bring in Docker, Format and FastCGI at once, make filesystem access mandatory for sources and carry forward overlapping file representations.

- **Outcome:** rejected (the mandatory source API conflicts with the accepted boundary, and the branch does not currently preserve mutable workspace state across stages).

## Evidence and limits

- Local evidence was read from `main` at `b5f31c8` and `origin/filesystem-apis` at `bad9f55`, including `src/message/message.go`, `src/connectors/docker/dockerrunner.go` and `src/common/fsutil/{basepath,memmap,utils}.go` on the branch. [Git source on main](../../src/connectors/git/gitsource.go), [HTTP source](../../src/connectors/http/httpsource.go), [NATS message](../../src/connectors/nats/natsmessage.go), [CLI runner](../../src/connectors/cli/clirunner.go).
- Prior work established bridge-owned settlement and propagated cancellation through the runner contract. Both are linked in frontmatter.
- captured: https://github.com/coder/acp-go-sdk/releases — crawldown failed: DNS lookup. Browser fallback shows `v0.20.0` marked Latest and lists `v0.13.5` as an older release. This is an upstream observation without a retained SDT capture. [SDK releases](https://github.com/coder/acp-go-sdk/releases).
- captured: https://agentclientprotocol.com/protocol/v1/overview — crawldown failed: DNS lookup. Browser fallback describes capability negotiation, session updates and cancellation. Treat actual compatibility and permission behavior as unverified. [ACP protocol overview](https://agentclientprotocol.com/protocol/v1/overview).
- Static review and merge simulation only. Runtime behavior under Docker, brokers, cancellation and real agent processes remains unverified. Signal review: none.
- Reviewed notes SHA-256: `202b012424edb15cbb3ad3a8cd7e7ee43b70122bda238452da40f32266a21929`.
## Agent backends and filesystem policy (2026-12-01)

The user wants multiple ways to connect an agent, with Events Bridge controlling filesystem tool calls for both. The accepted first release still includes an isolated agent pilot and a patch for review. The design now allows two adapters behind a single job contract. Each receives the attempt context and workspace capability and returns its completion status. The bridge owns cancellation, audit records, patch generation and cleanup. The implementation order and library selection are separate decisions.

| Adapter | Filesystem control | Account and runtime |
| --- | --- | --- |
| ACP client | Route client-side read and write calls through the workspace service. Enable only supported capabilities. A subprocess with independent access can bypass callback policy. Use process isolation to prevent direct access to the real workspace, and qualify the chosen agent against this requirement. | Reuse the pattern in SDT, with per-attempt sessions and bounded turn cancellation. Codex with Luna Light is the proposed first agent. The local model cache lists `gpt-6-luna` with `low` effort. Availability of this pairing and mediated filesystem operations through the chosen ACP adapter need an end-to-end check. |
| Embedded agent library with model API | Register only explicit workspace functions. The model can request operations, and the same workspace service authorizes and executes them. Exclude shell, host filesystem tools and automatic tool discovery from the pilot. | Configure model endpoint and name plus a secret reference. Resolve the key in the backend, outside model tool inputs. Reuse the secret resolution convention in [the GPT connector](../../src/connectors/gpt/gptrunner.go). That connector currently performs a chat completion and has no agent loop. |

SDT at `49fbcf9` pins `coder/acp-go-sdk v0.13.5` and provides a useful local reference for session management, permission handling and refusal of terminal callbacks. Its `FileAuthorizer` applies to client-mediated calls. Its path resolution and later `os.ReadFile` / `os.WriteFile` are separate operations. Use a root-scoped filesystem service for actual I/O in Events Bridge. SDT's Go package is under `internal/`, so another module cannot import it directly. [SDT ACP client](../../../sdt/internal/acpbridge/client.go), [SDT session](../../../sdt/internal/acpbridge/session.go).

The shared workspace policy should explicitly allow operations and paths, bound returned and written bytes, and record decisions by attempt, backend, operation and path without recording file contents. Test the same authorized and denied operations with each adapter. For ACP, also show that a process cannot modify the real workspace without using the mediated path. If an adapter requires direct writable access, it fails the per-call filesystem control criterion. Keep repository verification in a separate bounded stage and generate the patch from observed changes.

For the API path, ADK Go and Genkit Go are candidates because their documentation presents app-defined tools. Treat provider fit, version, license and dependency footprint as evaluation criteria before adopting either. Building both adapters in the first release provides interoperability evidence but expands the delivery and acceptance matrix. Start with one adapter behind the common policy, then run that policy's checks against the second.

- captured: https://agentclientprotocol.com/protocol/v1/file-system — crawldown failed: DNS lookup. Browser fallback describes optional client capabilities for reading and writing text files.
- captured: https://adk.dev/tools-custom/function-tools/ — crawldown failed: DNS lookup. Browser fallback for initial candidate discovery.
- captured: https://genkit.dev/docs/go/tool-calling/ — crawldown failed: DNS lookup. Browser fallback for initial candidate discovery.
- **Backend order:** accepted (user, 2026-12-01). Validate ACP with Codex and Luna Light first. Evaluate the API backend second against the same filesystem policy. In the current shell Codex CLI is installed and neither codex-acp nor acpx resolves on PATH. The adapter and its filesystem mediation remain unverified.
- **API library:** accepted (user, 2026-12-01). Use ADK Go for the second backend. Register the shared workspace operations as explicit ADK tools. Before pinning a release, verify provider compatibility, license, dependency footprint and the tool API against the selected version.
