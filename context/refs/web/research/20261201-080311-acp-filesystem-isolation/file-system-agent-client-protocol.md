---
url: https://agentclientprotocol.com/protocol/v1/file-system
title: "File System - Agent Client Protocol"
saved_at: "2026-12-01T08:03:22Z"
description: Client filesystem access methods
---

# File System - Agent Client Protocol

v1

# File System

Copy pageCopy page

Client filesystem access methods

Copy pageCopy page

The filesystem methods allow Agents to read and write text files within the Client’s environment. These methods enable Agents to access unsaved editor state and allow Clients to track file modifications made during agent execution.

## [Navigate to header: Checking support](\#checking-support) Checking support

Before attempting to use filesystem methods, Agents **MUST** verify that the Client supports these capabilities by checking the [Client Capabilities](/protocol/v1/initialization#client-capabilities) field in the Client’s `initialize` request:

```
{
  "jsonrpc": "2.0",
  "id": 0,
  "method": "initialize",
  "params": {
    "protocolVersion": 1,
    "clientCapabilities": {
      "fs": {
        "readTextFile": true,
        "writeTextFile": true
      }
    }
  }
}

```

If `readTextFile` or `writeTextFile` is `false` or not present, the Agent **MUST NOT** attempt to call the corresponding filesystem method.

## [Navigate to header: Reading files](\#reading-files) Reading files

The `fs/read_text_file` method allows Agents to read text file contents from the Client’s filesystem, including unsaved changes in the editor.

```
{
  "jsonrpc": "2.0",
  "id": 3,
  "method": "fs/read_text_file",
  "params": {
    "sessionId": "sess_abc123def456",
    "path": "/home/user/project/src/main.py",
    "line": 10,
    "limit": 50
  }
}

```

[Navigate to header: sessionId](#param-session-id)

sessionId

SessionId

required

The [Session ID](/protocol/v1/session-setup#session-id) for this request. The
session determines which filesystem roots are in scope for the path.

[Navigate to header: path](#param-path)

path

string

required

Absolute path to the file to read

[Navigate to header: line](#param-line)

line

number

Optional line number to start reading from (1-based)

[Navigate to header: limit](#param-limit)

limit

number

Optional maximum number of lines to read

The Client responds with the file contents:

```
{
  "jsonrpc": "2.0",
  "id": 3,
  "result": {
    "content": "def hello_world():\n    print('Hello, world!')\n"
  }
}

```

## [Navigate to header: Writing files](\#writing-files) Writing files

The `fs/write_text_file` method allows Agents to write or update text files in the Client’s filesystem.

```
{
  "jsonrpc": "2.0",
  "id": 4,
  "method": "fs/write_text_file",
  "params": {
    "sessionId": "sess_abc123def456",
    "path": "/home/user/project/config.json",
    "content": "{\n  \"debug\": true,\n  \"version\": \"1.0.0\"\n}"
  }
}

```

[Navigate to header: sessionId](#param-session-id-1)

sessionId

SessionId

required

The [Session ID](/protocol/v1/session-setup#session-id) for this request. The
session determines which filesystem roots are in scope for the path.

[Navigate to header: path](#param-path-1)

path

string

required

Absolute path to the file to write.The Client **MUST** create the file if it doesn’t exist.

[Navigate to header: content](#param-content)

content

string

required

The text content to write to the file

The Client responds with an empty result on success:

```
{
  "jsonrpc": "2.0",
  "id": 4,
  "result": {}
}

```

## [Navigate to header: Security](\#security) Security

The Client performs these operations itself, so it is responsible for checking them. A permission request from the Agent does not replace the Client’s own checks.

- Clients **SHOULD** check requested paths against the session’s [root set](/protocol/v1/session-setup#workspace-root-security) at the time of use, and deny the request or ask the user outside them.
- Clients **SHOULD** ask the user before `fs/write_text_file` changes files that control execution or approval, such as version-control hooks, editor or Agent settings, and MCP configuration.

Was this page helpful?

YesNo

[Previous](/protocol/v1/elicitation) [Terminals\
\
Executing and managing terminal commands\
\
Next](/protocol/v1/terminals)

⌘I

[github](https://github.com/agentclientprotocol/agent-client-protocol)

[Powered byThis documentation is built and hosted on Mintlify, a developer documentation platform](https://www.mintlify.com?utm_campaign=poweredBy&utm_medium=referral&utm_source=zed-685ed6d6)

## On this page

Back to top

- [Checking support](#checking-support)
- [Reading files](#reading-files)
- [Writing files](#writing-files)
- [Security](#security)