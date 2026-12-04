---
url: https://adk.dev/live/
title: "Live and voice agents - Agent Development Kit (ADK)Agent Development Kit (ADK)"
saved_at: "2026-12-01T06:42:27Z"
description: Build powerful multi-agent systems with Agent Development Kit (ADK)
---

# Live and voice agents - Agent Development Kit (ADK)Agent Development Kit (ADK)

[Edit this page on GitHub](https://github.com/google/adk-docs/edit/main/docs/live/index.md "Edit this page on GitHub") [View this page as Markdown](https://adk.dev/live/index.md "View this page as Markdown")

## Live and voice agents [¶](\#live-and-voice-agents "Permanent link")

Supported in ADKPython v0.5.0Java v0.2.0Experimental

ADK is the framework for building live and voice agents. A live agent holds an open, two-way
connection with the user: instead of sending a message and waiting for a reply, the user and
the agent both speak, listen, and respond at the same time, and the user can interrupt the
agent mid-sentence the way people interrupt each other in real conversation. Live agents
accept text, audio, and video input and reply with text or speech.

A live agent is an ADK agent, built with the same agent, tool, and session abstractions you
use everywhere else. You describe the agent's behavior; ADK manages the real-time connection,
tool execution, and session state underneath. You can run a live agent end-to-end on the
[Gemini Live API](https://ai.google.dev/gemini-api/docs/live-api) with a [speech-to-speech](live-architectures-speech-to-speech.md)
model, or chain speech-to-text, any text LLM, and text-to-speech in a [cascaded pipeline](live-architectures-cascade.md).

## Build live agents [¶](\#build-live-agents "Permanent link")

- **Get started**

* * *

Build your first live agent and talk to it in the browser.
  - [Start here](live-get-started.md) — pick a language and build one
  - Jump straight to [Python](live-get-started-streaming-python.md) or
     [Java](live-get-started-streaming-java.md)
  - [Choose an architecture](live-architectures.md): [speech-to-speech](live-architectures-speech-to-speech.md) or [cascade](live-architectures-cascade.md)
- **Building**

* * *

The capability pages, roughly in the order you will need them.
  - [Sessions](live-sessions.md) — `run_live()`, resumption, scale
  - [Events](live-events.md) — what comes back and how to handle it
  - [Tools](live-tools.md) — automatic execution and streaming tools
  - [Workflows](live-workflows.md) — multi-agent under a live connection
  - [Audio and video](live-audio-video.md) — formats and streaming
  - [Configuration](live-configuration.md) — `RunConfig`, voice, transcription, turn detection
- **Production**

* * *

Take a live agent beyond `adk web`.
  - [Guardrails](live-guardrails.md) — screen what the user says and what the agent says back
  - [Evaluation](live-evaluation.md) — score voice conversations before you ship
  - [Build a custom server](live-custom-server.md)
  - [LiveKit](https://adk.dev/integrations/livekit/) — WebRTC and telephony without a custom server
  - [Supported models](live-models.md)

## Which kind of streaming do you need? [¶](\#which-kind-of-streaming-do-you-need "Permanent link")

"Streaming" covers three different things in ADK, and picking the wrong one is a common
source of confusion.

|  | What it does | User can interrupt? | Use it when | Where |
| --- | --- | --- | --- | --- |
| **Server-side streaming** | One-way flow from server to client, like a live feed. | No | You push dashboard or feed updates, not a conversation. | Outside ADK |
| **Token-level streaming** | Text arrives word by word, but you wait for it to finish before sending more. | No | You want a responsive text chat. | `StreamingMode.SSE` ( [Configuration](live-configuration.md#streamingmode-bidi-or-sse)) |
| **Bidirectional streaming** | Both sides speak, listen, and respond at once over one open connection. | **Yes** | You are building voice or video conversation. | `runner.run_live()` — these pages |

These pages are about the third row.

```
sequenceDiagram
    participant Client as User
    participant Agent

    Client->>Agent: "Explain the history of Japan"
    Agent->>Client: "Sure! Japan's history is a..." (partial)
    Client->>Agent: "Ah, wait."
    Agent->>Client: "OK, how can I help?" [interrupted: true]
```

## Why build live agents on ADK [¶](\#why-build-live-agents-on-adk "Permanent link")

The Live API gives you the streaming protocol. ADK gives you everything around it, so you
write agent behavior instead of streaming infrastructure.

|  | Raw Live API ( `google-genai`) | ADK |
| --- | --- | --- |
| Tool execution | Manual | [Automatic](live-tools.md#automatic-tool-execution) |
| Reconnection | Manual | [Automatic session resumption](live-sessions.md#session-resumption) |
| Events | Custom structures | [Unified event model](live-events.md) |
| Async coordination | Manual | [`LiveRequestQueue` \+ `run_live()`](live-sessions.md) |
| Session persistence | Manual | [SQL, Agent Platform, in-memory](sessions.md) |
| Multi-agent | Not available | [Workflows, sub-agents, transfer](live-workflows.md) |

## Demos and resources [¶](\#demos-and-resources "Permanent link")

- **LensMosaic: Visual Shopping with Live AI**

* * *

Merges live camera input, voice, and product discovery. Point your camera at any object
to find similar products. Built with ADK live agents, Gemini Embedding, Vector Search,
and FastAPI.
  - [Live demo](https://lens-mosaic-nhhfh7g7iq-uc.a.run.app)
  - [Source](https://github.com/kazunori279/lens-mosaic)
- **A Visual Guide to Bidi-streaming**

* * *

Diagrams and illustrations covering how streaming works and how to build interactive
agents with ADK.
  - [Read the post](https://medium.com/google-cloud/adk-bidi-streaming-a-visual-guide-to-real-time-multimodal-ai-agent-development-62dd08c81399)
- **Google ADK + Gemini Live API**

* * *

Using live agents for real-time audio/video, with a Python server example built on
`LiveRequestQueue`.
  - [Read the post](https://medium.com/google-cloud/google-adk-vertex-ai-live-api-125238982d5e)