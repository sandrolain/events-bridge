---
url: https://adk.dev/grounding/
title: "Grounding agents with data - Agent Development Kit (ADK)Agent Development Kit (ADK)"
saved_at: "2026-12-01T06:42:28Z"
description: Build powerful multi-agent systems with Agent Development Kit (ADK)
---

# Grounding agents with data - Agent Development Kit (ADK)Agent Development Kit (ADK)

[Edit this page on GitHub](https://github.com/google/adk-docs/edit/main/docs/grounding/index.md "Edit this page on GitHub") [View this page as Markdown](https://adk.dev/grounding/index.md "View this page as Markdown")

## Grounding agents with data [¶](\#grounding-agents-with-data "Permanent link")

Grounding is the process that connects your AI agents to external information sources, allowing them to generate more accurate, current, and verifiable responses. By grounding agent responses in authoritative data, you can reduce hallucinations and provide users with answers backed by reliable sources.

ADK supports multiple grounding approaches:

- **Google Search Grounding**: Connect agents to real-time web information for queries requiring current data like news, weather, or facts that may have changed since the model's training.
- **Grounding with Search**: Connect agents to your organization's private documents and enterprise data for queries requiring proprietary information.
- **Agentic RAG**: Build agents that reason about how to search, constructing queries and filters dynamically using Agent Retrieval, Knowledge Engine, or other retrieval systems.

- **Google Search Grounding**

* * *

Enable your agents to access real-time, authoritative information from the web. Learn how to set up Google Search grounding, understand the data flow, interpret grounded responses, and display citations to users.
  - [Understanding Google Search Grounding](grounding-google_search_grounding.md)
- **Grounding with Search**

* * *

Connect your agents to indexed enterprise documents and private data repositories. Learn how to configure Agent Search datastores, ground responses in your organization's knowledge base, and provide source attribution.
  - [Understanding Grounding with Search](grounding-grounding_with_search.md)
- **Blog post: 10-minute Agentic RAG with Vector Search 2.0 and ADK**

* * *

Learn how to build an Agentic RAG system that goes beyond simple retrieve-then-generate patterns. This article walks through building a travel agent that parses user intent, constructs metadata filters, and searches 2,000 London Airbnb listings using hybrid search with Vector Search 2.0 and ADK.
  - [Blog post: 10-minute Agentic RAG with Vector Search 2.0 and ADK](https://medium.com/google-cloud/10-minute-agentic-rag-with-the-new-vector-search-2-0-and-adk-655fff0bacac)
- **Deep Search Agent**

* * *

A production-ready fullstack research agent that transforms topics into comprehensive reports with citations. Features a two-phase workflow with human-in-the-loop plan approval, iterative search refinement, and multi-agent architecture for planning, researching, critiquing, and composing.
  - [Deep Search Agent](https://github.com/google/adk-samples/tree/main/core/python/deep-search)