---
url: https://adk.dev/apps/
title: "App workflow management class - Agent Development Kit (ADK)Agent Development Kit (ADK)"
saved_at: "2026-12-01T06:42:25Z"
description: Build powerful multi-agent systems with Agent Development Kit (ADK)
---

# App workflow management class - Agent Development Kit (ADK)Agent Development Kit (ADK)

[Edit this page on GitHub](https://github.com/google/adk-docs/edit/main/docs/apps/index.md "Edit this page on GitHub") [View this page as Markdown](https://adk.dev/apps/index.md "View this page as Markdown")

## App workflow management class [¶](\#app-workflow-management-class "Permanent link")

Supported in ADKPython v1.14.0TypeScript v1.4.0Java v0.1.0Kotlin v0.4.0

The **_App_** class is a top-level container for an entire Agent Development Kit
(ADK) agent workflow. It is designed to manage the lifecycle, configuration, and
state for a collection of agents grouped by a **_root agent_**. The **App** class
separates the concerns of an agent workflow's overall operational infrastructure
from individual agents' task-oriented reasoning.

Defining an **_App_** object in your ADK workflow is optional and changes how you
organize your agent code and run your agents. From a practical perspective, you
use the **_App_** class to configure the following features for your agent workflow:

- [**Context caching**](context-caching.md)
- [**Context compression**](context-compaction.md)
- [**Agent resume**](runtime-resume.md)
- [**Plugins**](plugins.md)

This guide explains how to use the App class for configuring and managing your
ADK agent workflows.

## Purpose of App Class [¶](\#purpose-of-app-class "Permanent link")

The **_App_** class addresses several architectural issues that arise when
building complex agentic systems:

- **Centralized configuration:** Provides a single, centralized location for
managing shared resources like API keys and database clients, avoiding the
need to pass configuration down through every agent.
- **Lifecycle management:** The **_App_** class includes **_on startup_** and
**_on shutdown_** hooks, which allow for reliable management of persistent
resources such as database connection pools or in-memory caches that need to
exist across multiple invocations.
- **State scope:** It defines an explicit boundary for application-level
state with an `app:*` prefix making the scope and lifetime of this state
clear to developers.
- **Unit of deployment:** The **_App_** concept establishes a formal _deployable_
_unit_, simplifying versioning, testing, and serving of agentic applications.

## Define an App object [¶](\#define-an-app-object "Permanent link")

The **_App_** class is used as the primary container of your agent workflow and
contains the root agent of the project. The **_root agent_** is the container
for the primary controller agent and any additional sub-agents.

### Define app with root agent [¶](\#define-app-with-root-agent "Permanent link")

Create a **_root agent_** for your workflow by creating an instance of the
**_Agent_** class. Then define an **_App_** object and configure it with
the **_root agent_** object and optional features, as shown in the following
sample code:

PythonTypeScriptJavaKotlin

agent.py

```
from google.adk.agents.llm_agent import Agent
from google.adk.apps import App

root_agent = Agent(
    model='gemini-flash-latest',
    name='greeter_agent',
    description='An agent that provides a friendly greeting.',
    instruction='Reply with Hello, World!',
)

app = App(
    name="agents",
    root_agent=root_agent,
    # Optionally include App-level features:
    # plugins, context_cache_config, events_compaction_config,
    # resumability_config
)

```

agent.ts

```
import {App, LlmAgent} from '@google/adk';

export const rootAgent = new LlmAgent({
  model: 'gemini-flash-latest',
  name: 'greeter_agent',
  description: 'An agent that provides a friendly greeting.',
  instruction: 'Reply with Hello, World!',
});

export const app = new App({
  name: 'agents',
  rootAgent: rootAgent,
  // Optionally include App-level features:
  // plugins, resumabilityConfig
});

```

AgentConfiguration.java

```
import com.google.adk.agents.LlmAgent;
import com.google.adk.apps.App;

LlmAgent rootAgent = LlmAgent.builder()
    .model("gemini-flash-latest")
    .name("greeter_agent")
    .description("An agent that provides a friendly greeting.")
    .instruction("Reply with Hello, World!")
    .build();

App app = App.builder()
    .name("agents")
    .rootAgent(rootAgent)
    // Optionally include App-level features:
    // .plugins(plugins)
    // .contextCacheConfig(contextCacheConfig)
    // .eventsCompactionConfig(eventsCompactionConfig)
    .build();

```

Agent.kt

```
import com.google.adk.kt.agents.Instruction
import com.google.adk.kt.agents.LlmAgent
import com.google.adk.kt.apps.App
import com.google.adk.kt.models.Gemini

val rootAgent =
    LlmAgent(
        model = Gemini(name = "gemini-flash-latest"),
        name = "greeter_agent",
        description = "An agent that provides a friendly greeting.",
        instruction = Instruction("Reply with Hello, World!"),
    )

val app =
    App(
        appName = "agents",
        rootAgent = rootAgent,
        // Optionally include App-level features:
        // plugins, resumabilityConfig, eventsCompactionConfig,
        // contextCacheConfig
    )

```

Recommended: Use `app` variable name

In your agent project code, set your **_App_** object to the variable name
`app` so it is compatible with the ADK command line interface runner tools.

### Run your App agent [¶](\#run-your-app-agent "Permanent link")

You can use the **_Runner_** class to run your agent workflow using the
`app` parameter, as shown in the following code sample:

PythonTypeScriptJavaKotlin

main.py

```
import asyncio
from dotenv import load_dotenv
from google.adk.runners import InMemoryRunner
from agent import app # import code from agent.py

load_dotenv() # load API keys and settings
# Set a Runner using the imported application object
runner = InMemoryRunner(app=app)

async def main():
    try:  # run_debug() requires ADK Python 1.18 or higher:
        response = await runner.run_debug("Hello there!")

    except Exception as e:
        print(f"An error occurred during agent execution: {e}")

if __name__ == "__main__":
    asyncio.run(main())

```

main.ts

```
import {InMemoryRunner, isFinalResponse, stringifyContent} from '@google/adk';
import {app} from './agent.js'; // import code from agent.ts

// Set a Runner using the imported application object
const runner = new InMemoryRunner({app});

async function main() {
  try {
    for await (const event of runner.runEphemeral({
      userId: 'user',
      newMessage: {role: 'user', parts: [{text: 'Hello there!'}]},
    })) {
      if (isFinalResponse(event) && event.content) {
        console.log(`Response: ${stringifyContent(event)}`);
      }
    }
  } catch (e) {
    console.error(`An error occurred during agent execution: ${e}`);
  }
}

main();

```

AppMain.java

```
import com.google.genai.types.Content;
import com.google.adk.runner.Runner;

public class AppMain {

  public static void main(String[] args) throws Exception {
    // Set a Runner using the application object

    App app = ...;

    Runner runner = Runner.builder()
        .app(app) // Use the 'app' object defined previously
        .build();

    runner.runAsync("user", "session-1", Content.fromParts(Part.fromText("Hello there!")))
        .filter(event -> event.finalResponse() && event.content().isPresent())
        .blockingSubscribe(event -> System.out.println("Response: " + event.stringifyContent()));
  }
}

```

Main.kt

```
import com.google.adk.kt.runners.InMemoryRunner
import com.google.adk.kt.types.Content
import com.google.adk.kt.types.Role
import kotlinx.coroutines.runBlocking

// Set a Runner using the application object defined in Agent.kt
val runner = InMemoryRunner(app = app)

fun main() =
    runBlocking {
        try {
            runner
                .runAsync(
                    userId = "user",
                    sessionId = "session-1",
                    newMessage = Content.fromText(Role.USER, "Hello there!"),
                ).collect { event ->
                    if (event.isFinalResponse && event.content != null) {
                        println("Response: ${event.contentText()}")
                    }
                }
        } catch (e: Exception) {
            println("An error occurred during agent execution: $e")
        }
    }

```

Version requirement for `Runner.run_debug()`

The `Runner.run_debug()` command requires ADK Python v1.18.0 or higher.
You can also use `Runner.run()`, which requires more setup code. For
more details, see the [Agent Runtime](runtime.md) guide.

PythonTypeScriptJavaKotlin

Run your App agent with the `main.py` code using the following command:

```
python3 main.py

```

Run your App agent with the `main.ts` code using the following command:

```
npx tsx main.ts

```

Run your App agent with the `AppMain.java` code using your build tool (e.g. Gradle `application` plugin):

```
./gradlew run

```

Run your App agent with the `Main.kt` code using your build tool, such as the Gradle `application` plugin:

```
./gradlew run

```

## Next steps [¶](\#next-steps "Permanent link")

For a more complete sample code implementation, see the
[Hello World App](https://github.com/google/adk-python/tree/main/contributing/samples/core/app)
code example.