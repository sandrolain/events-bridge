---
url: https://agentclientprotocol.com/protocol/v1/tool-calls
title: "Tool Calls - Agent Client Protocol"
saved_at: "2026-12-01T08:03:22Z"
description: How Agents report tool call execution
---

# Tool Calls - Agent Client Protocol

v1

# Tool Calls

Copy pageCopy page

How Agents report tool call execution

Copy pageCopy page

Tool calls are actions the language model asks the Agent to perform during a [prompt turn](/protocol/v1/prompt-turn), such as reading a file or running a command. The Agent executes them on the model’s behalf.Agents report tool calls through [`session/update`](/protocol/v1/prompt-turn#3-agent-reports-output) notifications, which Clients use to show progress and results to users.Agents run tool calls themselves. They may use Client capabilities such as [permission requests](#requesting-permission) or [file system access](/protocol/v1/file-system).

## [Navigate to header: Creating](\#creating) Creating

When the language model requests a tool invocation, the Agent **SHOULD** report it to the Client:

```
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_abc123def456",
    "update": {
      "sessionUpdate": "tool_call",
      "toolCallId": "call_001",
      "title": "Reading configuration file",
      "name": "read_file",
      "kind": "read",
      "status": "pending"
    }
  }
}

```

[Navigate to header: toolCallId](#param-tool-call-id)

toolCallId

ToolCallId

required

A unique identifier for this tool call within the session

[Navigate to header: title](#param-title)

title

string

required

A human-readable title describing what the tool is doing

[Navigate to header: name](#param-name)

name

string

The programmatic name of the invoked tool, such as `read_file`. This
identifies which tool is being used. `title` describes this invocation for
users, while `kind` provides a coarse presentation category. If omitted or
`null` on the initial tool call, no name is provided. Names are opaque,
informational metadata and do not advertise a capability or grant
authorization. Agents **SHOULD** include the name when available and **SHOULD**
**NOT** change it later except to correct metadata.

[Navigate to header: kind](#param-kind)

kind

ToolKind

The category of tool being invoked.

Showkinds

- `read` \- Reading files or data
- `edit` \- Modifying files or content
- `delete` \- Removing files or data
- `move` \- Moving or renaming files
- `search` \- Searching for information
- `execute` \- Running commands or code
- `think` \- Internal reasoning or planning
- `fetch` \- Retrieving external data
- `switch_mode` \- Switching the session mode
- `other` \- Other tool types (default)

Tool kinds help Clients choose appropriate icons and optimize how they display tool execution progress.

[Navigate to header: status](#param-status)

status

ToolCallStatus

The current [execution status](#status) (defaults to `pending`)

[Navigate to header: content](#param-content)

content

ToolCallContent\[\]

[Content produced](#content) by the tool call

[Navigate to header: locations](#param-locations)

locations

ToolCallLocation\[\]

[File locations](#following-the-agent) affected by this tool call

[Navigate to header: rawInput](#param-raw-input)

rawInput

unknown

The raw input sent to the tool. Any JSON value is accepted, including objects,
arrays, strings, numbers, booleans, and `null`.

[Navigate to header: rawOutput](#param-raw-output)

rawOutput

unknown

The raw output returned by the tool. Any JSON value is accepted, including
objects, arrays, strings, numbers, booleans, and `null`.

Omission and `null` are equivalent for `rawInput` and `rawOutput`.
On an initial tool call, both mean no value is provided. On a tool call
update, both leave the previously reported value unchanged.

## [Navigate to header: Updating](\#updating) Updating

As tools execute, Agents send updates to report progress and results.Updates use the `session/update` notification with `tool_call_update`:

```
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_abc123def456",
    "update": {
      "sessionUpdate": "tool_call_update",
      "toolCallId": "call_001",
      "status": "in_progress",
      "content": [
        {
          "type": "content",
          "content": {
            "type": "text",
            "text": "Found 3 configuration files..."
          }
        }
      ]
    }
  }
}

```

All fields except `toolCallId` are optional in updates. Only the fields being changed need to be included.For `name`, a string sets or replaces the tool name. Omission and `null` both
leave the existing name unchanged, so a previously reported name cannot be cleared.

## [Navigate to header: Requesting permission](\#requesting-permission) Requesting permission

The Agent **MAY** request permission from the user before executing a tool call by calling the `session/request_permission` method:

```
{
  "jsonrpc": "2.0",
  "id": 5,
  "method": "session/request_permission",
  "params": {
    "sessionId": "sess_abc123def456",
    "toolCall": {
      "toolCallId": "call_001"
    },
    "options": [
      {
        "optionId": "allow-once",
        "name": "Allow once",
        "kind": "allow_once"
      },
      {
        "optionId": "reject-once",
        "name": "Reject",
        "kind": "reject_once"
      }
    ]
  }
}

```

[Navigate to header: sessionId](#param-session-id)

sessionId

SessionId

required

The session ID for this request

[Navigate to header: toolCall](#param-tool-call)

toolCall

ToolCallUpdate

required

The tool call update containing details about the operation

[Navigate to header: options](#param-options)

options

PermissionOption\[\]

required

Available [permission options](#permission-options) for the user to choose
from

The Client responds with the user’s decision:

```
{
  "jsonrpc": "2.0",
  "id": 5,
  "result": {
    "outcome": {
      "outcome": "selected",
      "optionId": "allow-once"
    }
  }
}

```

Clients **MAY** automatically allow or reject permission requests according to the user settings.If the current prompt turn gets [cancelled](/protocol/v1/prompt-turn#cancellation), the Client **MUST** respond with the `"cancelled"` outcome:

```
{
  "jsonrpc": "2.0",
  "id": 5,
  "result": {
    "outcome": {
      "outcome": "cancelled"
    }
  }
}

```

[Navigate to header: outcome](#param-outcome)

outcome

RequestPermissionOutcome

required

The user’s decision, either: - `cancelled` \- The [prompt turn was\
cancelled](/protocol/v1/prompt-turn#cancellation) \- `selected` with an
`optionId` \- The ID of the selected permission option

### [Navigate to header: Permission options](\#permission-options) Permission options

Each permission option provided to the Client contains:

[Navigate to header: optionId](#param-option-id)

optionId

string

required

Unique identifier for this option

[Navigate to header: name](#param-name-1)

name

string

required

Human-readable label to display to the user

[Navigate to header: kind](#param-kind-1)

kind

PermissionOptionKind

required

A hint to help Clients choose appropriate icons and UI treatment for each option.

- `allow_once` \- Allow this operation only this time
- `allow_always` \- Allow this operation and remember the choice
- `reject_once` \- Reject this operation only this time
- `reject_always` \- Reject this operation and remember the choice

The Agent owns remembered decisions. When the user selects an `allow_always` or
`reject_always` option, the Agent stores the decision, decides its scope (for
example a tool, a command, or a directory) and how long it lasts, and applies
it by not asking again. `kind` is only a UI hint. The option `name` describes
the scope.

### [Navigate to header: Security](\#security) Security

- Clients **SHOULD** describe the operation from the tool call’s `kind`, `locations`, and content, present `title` as Agent-authored text, and show commands and paths in full.
- Agents **SHOULD NOT** give an option a `name` that contradicts its `kind`, and **SHOULD** act on a selected option according to its known `kind`.
- Automatic approval **SHOULD NOT** rely only on `title` or option `name`.
- Agents **SHOULD NOT** treat an outcome they don’t recognize as approval.
- Agents **SHOULD** perform only the operation the approved request described, and **SHOULD** request again if the command or resolved target changes.
- Agents **SHOULD** state the scope of a remembered decision ( `allow_always`, `reject_always`) in the option `name` and **SHOULD NOT** apply it beyond that scope.
- Agents **SHOULD NOT** switch to a mode or configuration that reduces user oversight without user action.

## [Navigate to header: Status](\#status) Status

Tool calls progress through different statuses during their lifecycle:

[Navigate to header: pending](#param-pending)

pending

The tool call hasn’t started running yet because the input is either streaming
or awaiting approval

[Navigate to header: in_progress](#param-in-progress)

in\_progress

The tool call is currently running

[Navigate to header: completed](#param-completed)

completed

The tool call completed successfully

[Navigate to header: failed](#param-failed)

failed

The tool call failed with an error

## [Navigate to header: Content](\#content) Content

Tool calls can produce different types of content:

### [Navigate to header: Regular content](\#regular-content) Regular content

Standard [content blocks](/protocol/v1/content) like text, images, or resources:

```
{
  "type": "content",
  "content": {
    "type": "text",
    "text": "Analysis complete. Found 3 issues."
  }
}

```

### [Navigate to header: Diffs](\#diffs) Diffs

File modifications shown as diffs:

```
{
  "type": "diff",
  "path": "/home/user/project/src/config.json",
  "oldText": "{\n  \"debug\": false\n}",
  "newText": "{\n  \"debug\": true\n}"
}

```

[Navigate to header: path](#param-path)

path

string

required

The absolute file path being modified

[Navigate to header: oldText](#param-old-text)

oldText

string

The original content (null for new files)

[Navigate to header: newText](#param-new-text)

newText

string

required

The new content after modification

### [Navigate to header: Terminals](\#terminals) Terminals

Live terminal output from command execution:

```
{
  "type": "terminal",
  "terminalId": "term_xyz789"
}

```

[Navigate to header: terminalId](#param-terminal-id)

terminalId

string

required

The ID of a terminal created with `terminal/create`

When a terminal is embedded in a tool call, the Client displays live output as it’s generated and continues to display it even after the terminal is released.

Learn more about Terminals

### [Navigate to header: Sessions](\#sessions) Sessions

A session content item links the tool call to another session
it operates on, such as a [subagent](/protocol/v1/subagents) it spawned or waits on:

```
{
  "type": "session",
  "sessionId": "sess_child_1"
}

```

[Navigate to header: sessionId](#param-session-id-1)

sessionId

string

required

The referenced session. It **MUST** already be known through ordinary session
setup or a `subagent_update` announcement.

Optional nullable `_meta` is scoped to this content item. Omission and `null`
both mean that no item metadata was provided. A tool call can reference several
sessions. The reference is display-only. It does not establish ownership,
enable Client-initiated controls on the referenced session, or report that
session’s work state. Agents send it only when the Client advertises the `subagents` capability. The reference does not
report a message a parent sends a child. The Agent reports that message as a
[session-directed message](/protocol/v1/prompt-turn#session-directed-messages).`content` on `tool_call_update` replaces the whole array, so an Agent that
sends new content includes the session references again. When a tool addresses
a session by a name or another handle, the Agent adds a reference only if it
can resolve the handle to a known session.

## [Navigate to header: Following the Agent](\#following-the-agent) Following the Agent

Tool calls can report the file locations they’re working with. Clients can use this to follow along, showing which files the Agent is reading or modifying as it works.

```
{
  "path": "/home/user/project/src/main.py",
  "line": 42
}

```

[Navigate to header: path](#param-path-1)

path

string

required

The absolute file path being accessed or modified

[Navigate to header: line](#param-line)

line

integer \| null

Optional 1-based line number within the file, represented as an unsigned
32-bit integer. Omission and `null` are equivalent and mean no specific line
was provided.

Locations are display metadata and do not grant file access. Clients **SHOULD NOT** automatically open locations outside the session’s [root set](/protocol/v1/session-setup#workspace-root-security).

Was this page helpful?

YesNo

[Previous](/protocol/v1/content) [Agent Plan\
\
How Agents communicate their execution plans\
\
Next](/protocol/v1/agent-plan)

⌘I

[github](https://github.com/agentclientprotocol/agent-client-protocol)

[Powered byThis documentation is built and hosted on Mintlify, a developer documentation platform](https://www.mintlify.com?utm_campaign=poweredBy&utm_medium=referral&utm_source=zed-685ed6d6)

## On this page

Back to top

- [Creating](#creating)
- [Updating](#updating)
- [Requesting permission](#requesting-permission)
  - [Permission options](#permission-options)
  - [Security](#security)
- [Status](#status)
- [Content](#content)
  - [Regular content](#regular-content)
  - [Diffs](#diffs)
  - [Terminals](#terminals)
  - [Sessions](#sessions)
- [Following the Agent](#following-the-agent)