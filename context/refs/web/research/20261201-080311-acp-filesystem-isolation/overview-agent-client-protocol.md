---
url: https://agentclientprotocol.com/protocol/v1/overview
title: "Overview - Agent Client Protocol"
saved_at: "2026-12-01T08:03:22Z"
description: How the Agent Client Protocol works
---

# Overview - Agent Client Protocol

v1

# Overview

Copy pageCopy page

How the Agent Client Protocol works

Copy pageCopy page

The Agent Client Protocol allows [Agents](#agent) and [Clients](#client) to communicate by exposing methods that each side can call and sending notifications to inform each other of events.The key words **MUST**, **MUST NOT**, **REQUIRED**, **SHALL**, **SHALL NOT**, **SHOULD**, **SHOULD NOT**, **RECOMMENDED**, **NOT RECOMMENDED**, **MAY**, and **OPTIONAL** in the protocol pages and schema descriptions are to be interpreted as described in [RFC 2119](https://datatracker.ietf.org/doc/html/rfc2119) and [RFC 8174](https://datatracker.ietf.org/doc/html/rfc8174) when, and only when, they appear in all capitals, as shown here.

## [Navigate to header: Communication Model](\#communication-model) Communication Model

The protocol follows the [JSON-RPC 2.0](https://www.jsonrpc.org/specification) specification with two types of messages:

- Methods are request-response pairs that expect a result or error.
- Notifications are one-way messages that don’t expect a response.

## [Navigate to header: Message flow](\#message-flow) Message flow

A typical flow follows this pattern:

1

Initialization Phase

- Client → Agent: `initialize` to establish connection
- Client: completes an advertised authentication flow if required. For example,
`authenticate` for an Agent-handled method or launch and reconnect for a
terminal method

2

Session Setup - either:

- Client → Agent: `session/new` to create a new session
- Client → Agent: `session/load` to resume an existing session if supported

3

Prompt Turn

- Client → Agent: `session/prompt` to send user message
- Agent → Client: `session/update` notifications for progress updates and user-facing notices
- Agent → Client: File operations or permission requests as needed
- Client → Agent: `session/cancel` to interrupt processing if needed
- Turn ends and the Agent sends the `session/prompt` response with a stop reason

## [Navigate to header: Agent](\#agent) Agent

Agents are programs that use generative AI to autonomously modify code. They typically run as subprocesses of the Client.

### [Navigate to header: Baseline methods](\#baseline-methods) Baseline methods

[Navigate to header: initialize](#param-initialize)

initialize

[Negotiate versions and exchange capabilities.](/protocol/v1/initialization).

[Navigate to header: authenticate](#param-authenticate)

authenticate

Authenticate with the Agent (if required).

[Navigate to header: session/new](#param-session-new)

session/new

[Create a new conversation\
session](/protocol/v1/session-setup#creating-a-session).

[Navigate to header: session/prompt](#param-session-prompt)

session/prompt

[Send user prompts](/protocol/v1/prompt-turn#1-user-message) to the Agent.

### [Navigate to header: Optional methods](\#optional-methods) Optional methods

[Navigate to header: session/load](#param-session-load)

session/load

[Load an existing session](/protocol/v1/session-setup#loading-sessions)
(requires `loadSession` capability).

[Navigate to header: logout](#param-logout)

logout

[End the current authenticated state](/protocol/v1/authentication#logging-out)
(requires `agentCapabilities.auth.logout` capability).

[Navigate to header: session/set_mode](#param-session-set-mode)

session/set\_mode

[Switch between agent operating\
modes](/protocol/v1/session-modes#setting-the-current-mode).

### [Navigate to header: Notifications](\#notifications) Notifications

[Navigate to header: session/cancel](#param-session-cancel)

session/cancel

[Cancel ongoing operations](/protocol/v1/prompt-turn#cancellation) (no
response expected).

## [Navigate to header: Client](\#client) Client

Clients provide the interface between users and agents. They are typically code editors (IDEs, text editors) but can also be other UIs for interacting with agents. Clients manage the environment, handle user interactions, and control access to resources.

### [Navigate to header: Baseline methods](\#baseline-methods-2) Baseline methods

[Navigate to header: session/request_permission](#param-session-request-permission)

session/request\_permission

[Request user authorization](/protocol/v1/tool-calls#requesting-permission)
for tool calls.

### [Navigate to header: Optional methods](\#optional-methods-2) Optional methods

[Navigate to header: fs/read_text_file](#param-fs-read-text-file)

fs/read\_text\_file

[Read file contents](/protocol/v1/file-system#reading-files) (requires
`fs.readTextFile` capability).

[Navigate to header: fs/write_text_file](#param-fs-write-text-file)

fs/write\_text\_file

[Write file contents](/protocol/v1/file-system#writing-files) (requires
`fs.writeTextFile` capability).

[Navigate to header: terminal/create](#param-terminal-create)

terminal/create

[Create a new terminal](/protocol/v1/terminals) (requires `terminal`
capability).

[Navigate to header: terminal/output](#param-terminal-output)

terminal/output

Get terminal output and exit status (requires `terminal` capability).

[Navigate to header: terminal/release](#param-terminal-release)

terminal/release

Release a terminal (requires `terminal` capability).

[Navigate to header: terminal/wait_for_exit](#param-terminal-wait-for-exit)

terminal/wait\_for\_exit

Wait for terminal command to exit (requires `terminal` capability).

[Navigate to header: terminal/kill](#param-terminal-kill)

terminal/kill

Kill terminal command without releasing (requires `terminal` capability).

[Navigate to header: elicitation/create](#param-elicitation-create)

elicitation/create

[Request structured information from the user](/protocol/v1/elicitation)
(requires the matching `elicitation` mode capability).

### [Navigate to header: Notifications](\#notifications-2) Notifications

[Navigate to header: elicitation/complete](#param-elicitation-complete)

elicitation/complete

[Report completion of an out-of-band URL\
interaction](/protocol/v1/elicitation#url-completion) (no response expected).

[Navigate to header: session/update](#param-session-update)

session/update

[Send session updates](/protocol/v1/prompt-turn#3-agent-reports-output) to
inform the Client of changes (no response expected). This includes:

- [Message chunks](/protocol/v1/content) (agent, user, thought)
- [Tool calls and updates](/protocol/v1/tool-calls)
- [Plans](/protocol/v1/agent-plan)
- [Available commands updates](/protocol/v1/slash-commands#advertising-commands)
- [Mode changes](/protocol/v1/session-modes#from-the-agent)
- [User-facing notices](/protocol/v1/prompt-turn#session-notices)
- [Context compactions](/protocol/v1/prompt-turn#session-compaction)
- [Subagent sessions](/protocol/v1/subagents)

## [Navigate to header: Argument requirements](\#argument-requirements) Argument requirements

- All file paths in the protocol **MUST** be absolute.
- Line numbers are 1-based

## [Navigate to header: Error handling](\#error-handling) Error handling

All methods follow standard JSON-RPC 2.0 [error handling](https://www.jsonrpc.org/specification#error_object):

- Successful responses include a `result` field
- Errors include an `error` object with `code` and `message`
- Notifications never receive responses (success or error)

See [Errors](/protocol/v1/error) for the error codes ACP uses and when to use them.

## [Navigate to header: Conventions](\#conventions) Conventions

Unless explicitly defined otherwise in the schema, ACP-defined JSON object property keys use `camelCase`. String values carried by discriminator fields use `snake_case`. The JSON-RPC envelope fields ( `jsonrpc`, `id`, `method`, `params`, `result`, and `error`) follow the JSON-RPC 2.0 specification.

## [Navigate to header: Extensibility](\#extensibility) Extensibility

Implementations can extend the protocol without breaking compatibility:

- Add custom data using `_meta` fields
- Create custom methods by prefixing their name with underscore ( `_`)
- Advertise custom capabilities during initialization

See [Extensibility](/protocol/v1/extensibility) for details.

## [Navigate to header: Next steps](\#next-steps) Next steps

- [Security Considerations](/protocol/v1/security) covers the trust model. Read it before shipping an Agent or Client.
- [Initialization](/protocol/v1/initialization) covers version and capability negotiation.
- [Session Setup](/protocol/v1/session-setup) covers creating and loading sessions.
- [Prompt Turn](/protocol/v1/prompt-turn) covers the prompt turn lifecycle.
- [Extensibility](/protocol/v1/extensibility) covers custom data, methods, and capabilities.
- The [Test Compatibility Kit](/libraries/testing) checks an Agent implementation against the protocol.

Was this page helpful?

YesNo

[Previous](/get-started/registry) [Initialization\
\
How all Agent Client Protocol connections begin\
\
Next](/protocol/v1/initialization)

⌘I

[github](https://github.com/agentclientprotocol/agent-client-protocol)

[Powered byThis documentation is built and hosted on Mintlify, a developer documentation platform](https://www.mintlify.com?utm_campaign=poweredBy&utm_medium=referral&utm_source=zed-685ed6d6)

## On this page

Back to top

- [Communication Model](#communication-model)
- [Message flow](#message-flow)
- [Agent](#agent)
  - [Baseline methods](#baseline-methods)
  - [Optional methods](#optional-methods)
  - [Notifications](#notifications)
- [Client](#client)
  - [Baseline methods](#baseline-methods-2)
  - [Optional methods](#optional-methods-2)
  - [Notifications](#notifications-2)
- [Argument requirements](#argument-requirements)
- [Error handling](#error-handling)
- [Conventions](#conventions)
- [Extensibility](#extensibility)
- [Next steps](#next-steps)