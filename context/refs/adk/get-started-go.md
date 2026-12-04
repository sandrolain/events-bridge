---
url: https://adk.dev/get-started/go/
title: "Go - Agent Development Kit (ADK)Agent Development Kit (ADK)"
saved_at: "2026-12-01T06:42:17Z"
description: Build powerful multi-agent systems with Agent Development Kit (ADK)
---

# Go - Agent Development Kit (ADK)Agent Development Kit (ADK)

[Edit this page on GitHub](https://github.com/google/adk-docs/edit/main/docs/get-started/go.md "Edit this page on GitHub") [View this page as Markdown](https://adk.dev/get-started/go/index.md "View this page as Markdown")

## Go Quickstart for ADK [¶](\#go-quickstart-for-adk "Permanent link")

This guide shows you how to get up and running with Agent Development Kit
for Go. Before you start, make sure you have the following installed:

- Go 1.26.10 or higher
- ADK Go v2.0.0 or later

What's new in ADK Go 2.0

ADK Go 2.0 introduces graph-based workflow agents, parallel and loop
execution primitives, and Human-in-the-Loop tool confirmation. See the
[ADK 2.0 release page](2.md) for the full list of new features and
migration guidance.

## Create an agent project [¶](\#create-an-agent-project "Permanent link")

Create an agent project with the following files and directory structure:

```
my_agent/
    agent.go    # main agent code
    .env        # API keys or project IDs

```

Create this project structure using the command line

WindowsMacOS / Linux

```
mkdir my_agent\
type nul > my_agent\agent.go
type nul > my_agent\env.bat

```

```
mkdir -p my_agent/ && \
    touch my_agent/agent.go && \
    touch my_agent/.env

```

### Define the agent code [¶](\#define-the-agent-code "Permanent link")

Create the code for a basic agent that uses the built-in
[Google Search tool](https://adk.dev/integrations/google-search/). Add the
following code to the `my_agent/agent.go` file in your project directory:

my\_agent/agent.go

```
package main

import (
    "context"
    "log"
    "os"

    "google.golang.org/adk/v2/agent"
    "google.golang.org/adk/v2/agent/llmagent"
    "google.golang.org/adk/v2/cmd/launcher"
    "google.golang.org/adk/v2/cmd/launcher/full"
    "google.golang.org/adk/v2/model/gemini"
    "google.golang.org/adk/v2/tool"
    "google.golang.org/adk/v2/tool/geminitool"
    "google.golang.org/genai"
)

func main() {
    ctx := context.Background()

    model, err := gemini.NewModel(ctx, "gemini-flash-latest", &genai.ClientConfig{
        APIKey: os.Getenv("GOOGLE_API_KEY"),
    })
    if err != nil {
        log.Fatalf("Failed to create model: %v", err)
    }

    timeAgent, err := llmagent.New(llmagent.Config{
        Name:        "hello_time_agent",
        Model:       model,
        Description: "Tells the current time in a specified city.",
        Instruction: "You are a helpful assistant that tells the current time in a city.",
        Tools: []tool.Tool{
            geminitool.GoogleSearch{},
        },
    })
    if err != nil {
        log.Fatalf("Failed to create agent: %v", err)
    }

    config := &launcher.Config{
        AgentLoader: agent.NewSingleLoader(timeAgent),
    }

    l := full.NewLauncher()
    if err = l.Execute(ctx, config, os.Args[1:]); err != nil {
        log.Fatalf("Run failed: %v\n\n%s", err, l.CommandLineSyntax())
    }
}

```

### Configure project and dependencies [¶](\#configure-project-and-dependencies "Permanent link")

Initialize your module, add ADK Go 2.0 as a pinned dependency, then let `go mod
tidy` resolve the remaining packages based on the `import` statements in your
agent code file:

```
go mod init my-agent/main
go get google.golang.org/adk/v2
go mod tidy

```

### Set your API key [¶](\#set-your-api-key "Permanent link")

This project uses the Gemini API, which requires an API key. If you
don't already have Gemini API key, create a key in Google AI Studio on the
[API Keys](https://aistudio.google.com/app/apikey) page.

In a terminal window, write your API key into the `.env` or `env.bat` file of
your project to set environment variables:

MacOS / LinuxWindows PowerShellWindows Command Prompt

Update: my\_agent/.env

```
echo 'export GOOGLE_API_KEY="YOUR_API_KEY"' > .env

```

Update: my\_agent/env.bat

```
echo 'set GOOGLE_API_KEY="YOUR_API_KEY"' > env.bat

```

Update: my\_agent/env.bat

```
echo set GOOGLE_API_KEY="YOUR_API_KEY" > env.bat

```

Using other AI models with ADK

ADK supports the use of many generative AI models. For more
information on configuring other models in ADK agents, see
[Models & Authentication](agents-models.md).

## Run your agent [¶](\#run-your-agent "Permanent link")

You can run your ADK agent using the interactive command-line interface
you defined or the ADK web user interface provided by
the ADK Go command line tool. Both these options allow you to test and
interact with your agent.

### Run with command-line interface [¶](\#run-with-command-line-interface "Permanent link")

Run your agent using the following Go command:

Run from: my\_agent/ directory

```
# Remember to load keys and settings: source .env OR env.bat
go run agent.go

```

![adk-run.png](https://adk.dev/assets/adk-run.png)

### Run with web interface [¶](\#run-with-web-interface "Permanent link")

Run your agent with the ADK web interface using the following Go command:

Run from: my\_agent/ directory

```
# Remember to load keys and settings: source .env OR env.bat
go run agent.go web api webui

```

This command starts a web server with a chat interface for your agent. You can
access the web interface at `http://localhost:8080`. Select your agent at the
upper left corner and type a request.

![adk-web-dev-ui-chat.png](https://adk.dev/assets/adk-web-dev-ui-chat.png)

Caution: ADK Web for development only

ADK Web is **_not meant for use in production deployments_**. You should
use ADK Web for development and debugging purposes only.

## Next: Build your agent [¶](\#next-build-your-agent "Permanent link")

Now that you have ADK installed and your first agent running, try building
your own agent with our build guides:

- [Build your agent](tutorials.md)
- [Build graph-based workflows](graphs.md)
- [ADK Go workflow agents](agents-workflow-agents.md)