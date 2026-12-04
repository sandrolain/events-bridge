---
url: https://adk.dev/api-reference/cli/
title: ADK CLI documentation — ADK CLI 2.15.1 documentation
saved_at: "2026-12-01T06:42:29Z"
---

# ADK CLI documentation — ADK CLI 2.15.1 documentation

This page contains the auto-generated command-line reference for ADK 2.15.1.

## [adk](\#id21) [¶](\#adk "Link to this heading")

Agent Development Kit CLI tools.

Usage

```
adk [OPTIONS] COMMAND [ARGS]...

```

Options

--version [¶](#cmdoption-adk-version "Link to this definition")

Show the version and exit.

### [api\_server](\#id22) [¶](\#adk-api-server "Link to this heading")

Starts a FastAPI server for agents.

AGENTS\_DIR: The directory of agents (where each subdirectory is a single
agent containing agent.py, \_\_init\_\_.py, or root\_agent.yaml) or a path
pointing directly to a single agent folder.

This server’s endpoints are unauthenticated. Run it on a trusted network
only, and put it behind your own authentication and authorization layer
before exposing it to untrusted or public networks or serving multiple users.

Example:

> adk api\_server –session\_service\_uri=\[uri\] –port=\[port\] path/to/agents\_dir

Usage

```
adk api_server [OPTIONS] [AGENTS_DIR]

```

Options

--enable\_features<enable\_features> [¶](#cmdoption-adk-api_server-enable_features "Link to this definition")

Optional. Comma-separated list of feature names to enable. This provides an alternative to environment variables for enabling experimental features. Example: –enable\_features=JSON\_SCHEMA\_FOR\_FUNC\_DECL,PROGRESSIVE\_SSE\_STREAMING

--disable\_features<disable\_features> [¶](#cmdoption-adk-api_server-disable_features "Link to this definition")

Optional. Comma-separated list of feature names to disable. This provides an alternative to environment variables for disabling features. Example: –disable\_features=JSON\_SCHEMA\_FOR\_FUNC\_DECL,PROGRESSIVE\_SSE\_STREAMING

--host<host> [¶](#cmdoption-adk-api_server-host "Link to this definition")

Optional. The binding host of the server

Default:

`'127.0.0.1'`

--port<port> [¶](#cmdoption-adk-api_server-port "Link to this definition")

Optional. The port of the server

--allow\_origins<allow\_origins> [¶](#cmdoption-adk-api_server-allow_origins "Link to this definition")

Optional. Origins to allow for CORS. Can be literal origins (e.g., ‘ [https://example.com](https://example.com)’) or regex patterns prefixed with ‘regex:’ (e.g., ‘regex:https://.\*.example.com’).

--trace\_to\_cloud [¶](#cmdoption-adk-api_server-trace_to_cloud "Link to this definition")

Optional. Whether to enable cloud trace for telemetry.

Default:

`False`

--otel\_to\_cloud [¶](#cmdoption-adk-api_server-otel_to_cloud "Link to this definition")

Optional. Whether to write OTel data to Google Cloud Observability services - Cloud Trace and Cloud Logging.

Default:

`False`

--reload,--no-reload [¶](#cmdoption-adk-api_server-reload "Link to this definition")

Optional. Whether to enable auto reload for server. Not supported for Cloud Run.

--a2a [¶](#cmdoption-adk-api_server-a2a "Link to this definition")

Optional. Whether to enable A2A endpoint.

Default:

`False`

--reload\_agents [¶](#cmdoption-adk-api_server-reload_agents "Link to this definition")

Optional. Whether to enable live reload for agents changes.

Default:

`False`

--eval\_storage\_uri<eval\_storage\_uri> [¶](#cmdoption-adk-api_server-eval_storage_uri "Link to this definition")

Optional. The evals storage URI to store agent evals, supported URIs: gs://<bucket name> or file://<path>. When omitted, ADK\_EVAL\_STORAGE\_URI is used if set.

Optional. Comma-separated list of extra plugin classes or instances to enable (e.g., my.module.MyPluginClass or my.module.my\_plugin\_instance).

--url\_prefix<url\_prefix> [¶](#cmdoption-adk-api_server-url_prefix "Link to this definition")

Optional. URL path prefix when the application is mounted behind a reverse proxy or API gateway (e.g., ‘/api/v1’, ‘/adk’). This ensures generated URLs and redirects work correctly when the app is not served at the root path. Must start with ‘/’ if provided.

--avatar\_config<avatar\_config> [¶](#cmdoption-adk-api_server-avatar_config "Link to this definition")

Optional. AvatarConfig as an inline JSON object or a path to a JSON file. Applied only to /run\_live sessions whose client requests video output (modalities=VIDEO); other live sessions ignore it. If unset, video sessions use the pre-built ‘Kai’ avatar.

--max\_llm\_calls<max\_llm\_calls> [¶](#cmdoption-adk-api_server-max_llm_calls "Link to this definition")

Optional. Maximum number of LLM calls allowed for each agent run. Values less than or equal to zero disable the limit.

--trigger\_sources<trigger\_sources> [¶](#cmdoption-adk-api_server-trigger_sources "Link to this definition")

Optional. Comma-separated list of trigger sources to enable (e.g., ‘pubsub,eventarc’). Registers /apps/{app\_name}/trigger/\* endpoints for batch and event-driven agent invocations.

--trigger\_oidc\_audience<trigger\_oidc\_audience> [¶](#cmdoption-adk-api_server-trigger_oidc_audience "Link to this definition")

Optional. Expected audience for Google-signed OIDC bearer tokens on /apps/{app\_name}/trigger/\* endpoints. When set, requests without a valid token matching this audience are rejected with 401.

--trigger\_oidc\_service\_accounts<trigger\_oidc\_service\_accounts> [¶](#cmdoption-adk-api_server-trigger_oidc_service_accounts "Link to this definition")

Optional. Comma-separated list of allowed service account emails for Google-signed OIDC tokens on /apps/{app\_name}/trigger/\* endpoints. Requires –trigger\_oidc\_audience.

-v,--verbose [¶](#cmdoption-adk-api_server-v "Link to this definition")

Enable verbose (DEBUG) logging. Shortcut for –log\_level DEBUG.

Default:

`False`

--log\_level<log\_level> [¶](#cmdoption-adk-api_server-log_level "Link to this definition")

Optional. Set the logging level

Options:

DEBUG \| INFO \| WARNING \| ERROR \| CRITICAL

--session\_service\_uri<session\_service\_uri> [¶](#cmdoption-adk-api_server-session_service_uri "Link to this definition")

Optional. The URI of the session service.
If set, ADK uses this service.

If unset, ADK automatically connects to Agent Platform Sessions when

an Agent Platform environment is detected. Otherwise, it chooses a

default session service (see –use\_local\_storage).

\- Use ‘agentengine://<agent\_engine>’ to connect to Agent Engine

sessions. <agent\_engine> can either be the full qualified resource

name ‘projects/abc/locations/us-central1/reasoningEngines/123’ or

the resource id ‘123’.

\- Use ‘memory://’ to run with the in-memory session service.

\- Use ‘sqlite://<path\_to\_sqlite\_file>’ to connect to a SQLite DB.

for supported database URIs.

--artifact\_service\_uri<artifact\_service\_uri> [¶](#cmdoption-adk-api_server-artifact_service_uri "Link to this definition")

Optional. The URI of the artifact service.
If set, ADK uses this service.

If unset, ADK chooses a default artifact service (see

–use\_local\_storage).

\- Use ‘gs://<bucket\_name>’ to connect to the GCS artifact service.

\- Use ‘memory://’ to force the in-memory artifact service.

\- Use ‘ [file:/](file:/)/<path>’ to store artifacts in a custom local directory.

--use\_local\_storage,--no\_use\_local\_storage [¶](#cmdoption-adk-api_server-use_local_storage "Link to this definition")

Optional. Whether to use local .adk storage when explicit service URIs are unset, and an Agent Platform environment is not detected. Cannot be combined with explicit service URIs. When the agents directory isn’t writable (common in Cloud Run/Kubernetes), ADK falls back to in-memory unless overridden by ADK\_FORCE\_LOCAL\_STORAGE=1 or ADK\_DISABLE\_LOCAL\_STORAGE=1.

Default:

`True`

--memory\_service\_uri<memory\_service\_uri> [¶](#cmdoption-adk-api_server-memory_service_uri "Link to this definition")

Optional. The URI of the memory service.
If set, ADK uses this service.

If unset, ADK automatically connects to Agent Platform Memory Bank

when an Agent Platform environment is detected. Otherwise, it uses

the default memory service.

\- Use ‘rag://<rag\_corpus\_id>’ to connect to Vertex AI Rag Memory Service.

\- Use ‘agentengine://<agent\_engine>’ to connect to Agent Engine

sessions. <agent\_engine> can either be the full qualified resource

name ‘projects/abc/locations/us-central1/reasoningEngines/123’ or

the resource id ‘123’.

\- Use ‘sqlite:///<relative\_path>’ / ‘sqlite:////<absolute\_path>’ to connect to SQLite memory service.

\- Use ‘memory://’ to force the in-memory memory service.

--auto\_create\_session [¶](#cmdoption-adk-api_server-auto_create_session "Link to this definition")

Automatically create a session if it doesn’t exist when calling /run.

--with\_ui [¶](#cmdoption-adk-api_server-with_ui "Link to this definition")

Serve ADK Web UI if set.

--gemini\_enterprise\_app\_name<gemini\_enterprise\_app\_name> [¶](#cmdoption-adk-api_server-gemini_enterprise_app_name "Link to this definition")

The app\_name to register with Gemini Enterprise via [https://docs.cloud.google.com/gemini/enterprise/docs/register-and-manage-an-adk-agent](https://docs.cloud.google.com/gemini/enterprise/docs/register-and-manage-an-adk-agent)

--express\_mode [¶](#cmdoption-adk-api_server-express_mode "Link to this definition")

Whether or not to initialize the server in express mode. This is only supported when gemini\_enterprise\_app\_name is set. Defaults to False.

Arguments

AGENTS\_DIR [¶](#cmdoption-adk-api_server-arg-AGENTS_DIR "Link to this definition")

Optional argument

### [conformance](\#id23) [¶](\#adk-conformance "Link to this heading")

Conformance testing tools for ADK.

Usage

```
adk conformance [OPTIONS] COMMAND [ARGS]...

```

#### record [¶](\#adk-conformance-record "Link to this heading")

Generate ADK conformance test recordings from spec.yaml files.

NOTE: this is work in progress.

This command reads TestSpec specifications from spec.yaml files, executes
the specified test cases against agents, and writes the recorded agent
interactions next to each spec.yaml.

Expected directory structure:
category/name/spec.yaml (TestSpec) -> category/name/generated-recordings.yaml
and category/name/generated-session.yaml (‘-sse’ suffix in sse mode)

PATHS: One or more directories containing test case specifications.
If no paths are provided, defaults to ‘tests/’ directory.

STREAMING\_MODE: The streaming mode to record in: none or sse.

Examples:

Use default directory: adk conformance record none

Custom directories: adk conformance record tests/core tests/tool sse

Usage

```
adk conformance record [OPTIONS] [PATHS]... {none|sse|bidi}

```

Arguments

PATHS [¶](#cmdoption-adk-conformance-record-arg-PATHS "Link to this definition")

Optional argument(s)

STREAMING\_MODE [¶](#cmdoption-adk-conformance-record-arg-STREAMING_MODE "Link to this definition")

Required argument

#### test [¶](\#adk-conformance-test "Link to this heading")

Run conformance tests to verify agent behavior consistency.

Validates that agents produce consistent outputs by comparing against recorded
interactions or evaluating live execution results.

PATHS can be any number of folder paths. Each folder can either:
\- Contain a spec.yaml file directly (single test case)
\- Contain subdirectories with spec.yaml files (multiple test cases)

If no paths are provided, defaults to searching for the ‘tests’ folder.

TEST MODES:

replay : Verifies agent interactions match previously recorded behaviors

exactly. Compares LLM requests/responses and tool calls/results.

live : Runs evaluation-based verification (not yet implemented)

DIRECTORY STRUCTURE:

Test cases must follow this structure:

category/

test\_name/

spec.yaml # Test specification

generated-recordings.yaml # Recorded interactions (replay mode)

generated-session.yaml # Session data (replay mode)

generated-recordings-sse.yaml # Recorded SSE interactions (replay mode)

generated-session-sse.yaml # SSE Session data (replay mode)

REPORT GENERATION:

Use –generate\_report to create a Markdown report of test results.
Use –report\_dir to specify where the report should be saved.

EXAMPLES:

\# Run all tests in current directory’s ‘tests’ folder

adk conformance test

\# Run tests from specific folders

adk conformance test tests/core tests/tool

\# Run a single test case

adk conformance test tests/core/sys\_instruction\_001

\# Run in live mode (when available)

adk conformance test –mode=live tests/core

\# Generate a test report

adk conformance test –generate\_report

\# Generate a test report in a specific directory

adk conformance test –generate\_report –report\_dir=reports

Usage

```
adk conformance test [OPTIONS] [PATHS]...

```

Options

--mode<mode> [¶](#cmdoption-adk-conformance-test-mode "Link to this definition")

Test mode: ‘replay’ verifies against recorded interactions, ‘live’ runs evaluation-based verification.

Default:

`'replay'`

Options:

replay \| live

--generate\_report [¶](#cmdoption-adk-conformance-test-generate_report "Link to this definition")

Optional. Whether to generate a Markdown report of the test results.

Default:

`False`

--report\_dir<report\_dir> [¶](#cmdoption-adk-conformance-test-report_dir "Link to this definition")

Optional. Directory to store the generated report. Defaults to current directory.

--streaming-mode<streaming\_mode> [¶](#cmdoption-adk-conformance-test-streaming-mode "Link to this definition")Options:

None \| sse \| bidi

Arguments

PATHS [¶](#cmdoption-adk-conformance-test-arg-PATHS "Link to this definition")

Optional argument(s)

### [create](\#id24) [¶](\#adk-create "Link to this heading")

Creates a new app in the current folder with prepopulated agent template.

APP\_NAME: required, the folder of the agent source code.

Example:

> adk create path/to/my\_app

Usage

```
adk create [OPTIONS] APP_NAME

```

Options

--model<model> [¶](#cmdoption-adk-create-model "Link to this definition")

Optional. The model used for the root agent.

--api\_key<api\_key> [¶](#cmdoption-adk-create-api_key "Link to this definition")

Optional. The API Key needed to access the model, e.g. Google AI API Key.

--project<project> [¶](#cmdoption-adk-create-project "Link to this definition")

Optional. The Google Cloud Project for using VertexAI as backend.

--region<region> [¶](#cmdoption-adk-create-region "Link to this definition")

Optional. The Google Cloud Region for using VertexAI as backend.

--type<type> [¶](#cmdoption-adk-create-type "Link to this definition")

EXPERIMENTAL Optional. Type of agent to create: ‘config’ or ‘code’. ‘config’ is not ready for use so it defaults to ‘code’. It may change later once ‘config’ is ready for use.

Default:

`'CODE'`

Options:

CODE \| CONFIG

Arguments

APP\_NAME [¶](#cmdoption-adk-create-arg-APP_NAME "Link to this definition")

Required argument

### [deploy](\#id25) [¶](\#adk-deploy "Link to this heading")

Deploys agent to hosted environments.

Usage

```
adk deploy [OPTIONS] COMMAND [ARGS]...

```

#### agent\_engine [¶](\#adk-deploy-agent-engine "Link to this heading")

Deploys an agent to Agent Engine.

Example:

> 
> \# With Express Mode API Key
> adk deploy agent\_engine –api\_key=\[api\_key\] my\_agent
>
> 
> \# With Google Cloud Project and Region
> adk deploy agent\_engine –project=\[project\] –region=\[region\]
>
> > –display\_name=\[app\_name\] my\_agent
>
> 
> \# With a private Cloud Build worker pool (VPC-SC / private network)
> adk deploy agent\_engine –project=\[project\] –region=\[region\]
>
> > –worker\_pool=projects/\[project\]/locations/\[region\]/workerPools/\[pool\]
> > my\_agent
>
> 
> \# With a custom runtime service account
> adk deploy agent\_engine –project=\[project\] –region=\[region\]
>
> > –service\_account=my-agent@\[project\].iam.gserviceaccount.com
> > my\_agent

Usage

```
adk deploy agent_engine [OPTIONS] AGENT

```

Options

--api\_key<api\_key> [¶](#cmdoption-adk-deploy-agent_engine-api_key "Link to this definition")

Optional. The API key to use for Express Mode. If not provided, the API key from the GOOGLE\_API\_KEY environment variable will be used. It will only be used if GOOGLE\_GENAI\_USE\_ENTERPRISE is true. (It will override GOOGLE\_API\_KEY in the .env file if it exists.)

--project<project> [¶](#cmdoption-adk-deploy-agent_engine-project "Link to this definition")

Optional. Google Cloud project to deploy the agent. It will override GOOGLE\_CLOUD\_PROJECT in the .env file (if it exists). It will be ignored if api\_key is set.

--region<region> [¶](#cmdoption-adk-deploy-agent_engine-region "Link to this definition")

Optional. Google Cloud region to deploy the agent. It will override GOOGLE\_CLOUD\_LOCATION in the .env file (if it exists). It will be ignored if api\_key is set.

--staging\_bucket<staging\_bucket> [¶](#cmdoption-adk-deploy-agent_engine-staging_bucket "Link to this definition")

Deprecated. This argument is no longer required or used.

--agent\_engine\_id<agent\_engine\_id> [¶](#cmdoption-adk-deploy-agent_engine-agent_engine_id "Link to this definition")

Optional. ID of the Agent Engine instance to update if it exists (default: None, which means a new instance will be created). If project and region are set, this should be the resource ID, and the corresponding resource name in Agent Engine will be: projects/{project}/locations/{region}/reasoningEngines/{agent\_engine\_id}. If api\_key is set, then agent\_engine\_id is required to be the full resource name (i.e. projects/\*/locations/\*/reasoningEngines/\*).

--trace\_to\_cloud,--no-trace\_to\_cloud [¶](#cmdoption-adk-deploy-agent_engine-trace_to_cloud "Link to this definition")

NOTE: This flag is deprecated and will be removed in the future.

--otel\_to\_cloud [¶](#cmdoption-adk-deploy-agent_engine-otel_to_cloud "Link to this definition")

Optional. Whether to enable OpenTelemetry for Agent Engine.

--display\_name<display\_name> [¶](#cmdoption-adk-deploy-agent_engine-display_name "Link to this definition")

Optional. Display name of the agent in Agent Engine.

Default:

`''`

--description<description> [¶](#cmdoption-adk-deploy-agent_engine-description "Link to this definition")

Optional. Description of the agent in Agent Engine.

Default:

`''`

--adk\_app<adk\_app> [¶](#cmdoption-adk-deploy-agent_engine-adk_app "Link to this definition")

NOTE: This flag is deprecated and will be removed in the future.

--temp\_folder<temp\_folder> [¶](#cmdoption-adk-deploy-agent_engine-temp_folder "Link to this definition")

Optional. Temp folder for the generated Agent Engine source files. If the folder already exists, its contents will be removed. (default: a timestamped folder in the current working directory).

--adk\_app\_object<adk\_app\_object> [¶](#cmdoption-adk-deploy-agent_engine-adk_app_object "Link to this definition")

NOTE: This flag is deprecated and will be removed in the future.

--env\_file<env\_file> [¶](#cmdoption-adk-deploy-agent_engine-env_file "Link to this definition")

NOTE: This flag is deprecated and will be removed in the future.

--requirements\_file<requirements\_file> [¶](#cmdoption-adk-deploy-agent_engine-requirements_file "Link to this definition")

NOTE: This flag is deprecated and will be removed in the future.

--absolutize\_imports<absolutize\_imports> [¶](#cmdoption-adk-deploy-agent_engine-absolutize_imports "Link to this definition")

NOTE: This flag is deprecated and will be removed in the future.

--agent\_engine\_config\_file<agent\_engine\_config\_file> [¶](#cmdoption-adk-deploy-agent_engine-agent_engine_config_file "Link to this definition")

Optional. The filepath to the .agent\_engine\_config.json file to use. The values in this file will be overridden by the values set by other flags. (default: the .agent\_engine\_config.json file in the agent directory, if any.)

--validate-agent-import,--no-validate-agent-import [¶](#cmdoption-adk-deploy-agent_engine-validate-agent-import "Link to this definition")

Optional. Validate that the agent can be loaded at container startup before starting the server (enabled by default). Pass `--no-validate-agent-import` to skip.

--skip-agent-import-validation [¶](#cmdoption-adk-deploy-agent_engine-skip-agent-import-validation "Link to this definition")

Optional. Alias for –no-validate-agent-import; skips the container startup agent import validation.

--trigger\_sources<trigger\_sources> [¶](#cmdoption-adk-deploy-agent_engine-trigger_sources "Link to this definition")

Optional. Comma-separated list of trigger sources to enable (e.g., ‘pubsub,eventarc’). Registers /trigger/\* endpoints for batch and event-driven agent invocations.

--trigger\_oidc\_audience<trigger\_oidc\_audience> [¶](#cmdoption-adk-deploy-agent_engine-trigger_oidc_audience "Link to this definition")

Optional. Expected audience for Google-signed OIDC bearer tokens on /apps/{app\_name}/trigger/\* endpoints.

--trigger\_oidc\_service\_accounts<trigger\_oidc\_service\_accounts> [¶](#cmdoption-adk-deploy-agent_engine-trigger_oidc_service_accounts "Link to this definition")

Optional. Comma-separated list of allowed service account emails for Google-signed OIDC tokens on /apps/{app\_name}/trigger/\* endpoints.

--adk\_version<adk\_version> [¶](#cmdoption-adk-deploy-agent_engine-adk_version "Link to this definition")

Optional. The ADK version used in Agent Engine deployment. (default: the version in the dev environment)

Default:

`'2.15.1'`

--python\_version<python\_version> [¶](#cmdoption-adk-deploy-agent_engine-python_version "Link to this definition")

Optional. The Python version used in the container image. Overrides python\_version in .agent\_engine\_config.json when both are set. (default: python\_version from .agent\_engine\_config.json, or 3.11)

Optional. Additional local package paths (a file or directory) to stage and deploy alongside the agent, and make importable in the deployed image. A wheel (.whl), source archive (.tar.gz, .tgz, .zip), or a project directory (setup.py, or pyproject.toml declaring \[project\] or \[build-system\], without a root \_\_init\_\_.py) is installed with pip. Any other entry is placed at /app/<basename> and /app is added to PYTHONPATH, so a top-level name that matches an installed dependency will shadow it at runtime; pick distinct names. Repeatable.

--worker\_pool<worker\_pool> [¶](#cmdoption-adk-deploy-agent_engine-worker_pool "Link to this definition")

Optional. Cloud Build private worker pool resource name used to build the Agent Engine container image. Format: projects/{project}/locations/{location}/workerPools/{pool}. Required for VPC-SC / private-network environments that cannot use the default public Cloud Build pool. Overrides worker\_pool or build\_config.worker\_pool in .agent\_engine\_config.json.

--service\_account<service\_account> [¶](#cmdoption-adk-deploy-agent_engine-service_account "Link to this definition")

Optional. Google Cloud service account email used as the Agent Engine runtime identity (e.g. [my-agent@my-project.iam.gserviceaccount.com](mailto:my-agent%40my-project.iam.gserviceaccount.com)). Overrides GOOGLE\_CLOUD\_SERVICE\_ACCOUNT in the .env file and service\_account in .agent\_engine\_config.json. When omitted, Agent Engine uses its default service agent.

--session\_service\_uri<session\_service\_uri> [¶](#cmdoption-adk-deploy-agent_engine-session_service_uri "Link to this definition")

Optional. The URI of the session service.
If set, ADK uses this service.

If unset, ADK automatically connects to Agent Platform Sessions when

an Agent Platform environment is detected. Otherwise, it chooses a

default session service (see –use\_local\_storage).

\- Use ‘agentengine://<agent\_engine>’ to connect to Agent Engine

sessions. <agent\_engine> can either be the full qualified resource

name ‘projects/abc/locations/us-central1/reasoningEngines/123’ or

the resource id ‘123’.

\- Use ‘memory://’ to run with the in-memory session service.

\- Use ‘sqlite://<path\_to\_sqlite\_file>’ to connect to a SQLite DB.

for supported database URIs.

--artifact\_service\_uri<artifact\_service\_uri> [¶](#cmdoption-adk-deploy-agent_engine-artifact_service_uri "Link to this definition")

Optional. The URI of the artifact service.
If set, ADK uses this service.

If unset, ADK chooses a default artifact service (see

–use\_local\_storage).

\- Use ‘gs://<bucket\_name>’ to connect to the GCS artifact service.

\- Use ‘memory://’ to force the in-memory artifact service.

\- Use ‘ [file:/](file:/)/<path>’ to store artifacts in a custom local directory.

--use\_local\_storage,--no\_use\_local\_storage [¶](#cmdoption-adk-deploy-agent_engine-use_local_storage "Link to this definition")

Optional. Whether to use local .adk storage when explicit service URIs are unset, and an Agent Platform environment is not detected. Cannot be combined with explicit service URIs. When the agents directory isn’t writable (common in Cloud Run/Kubernetes), ADK falls back to in-memory unless overridden by ADK\_FORCE\_LOCAL\_STORAGE=1 or ADK\_DISABLE\_LOCAL\_STORAGE=1.

Default:

`False`

--memory\_service\_uri<memory\_service\_uri> [¶](#cmdoption-adk-deploy-agent_engine-memory_service_uri "Link to this definition")

Optional. The URI of the memory service.
If set, ADK uses this service.

If unset, ADK automatically connects to Agent Platform Memory Bank

when an Agent Platform environment is detected. Otherwise, it uses

the default memory service.

\- Use ‘rag://<rag\_corpus\_id>’ to connect to Vertex AI Rag Memory Service.

\- Use ‘agentengine://<agent\_engine>’ to connect to Agent Engine

sessions. <agent\_engine> can either be the full qualified resource

name ‘projects/abc/locations/us-central1/reasoningEngines/123’ or

the resource id ‘123’.

\- Use ‘sqlite:///<relative\_path>’ / ‘sqlite:////<absolute\_path>’ to connect to SQLite memory service.

\- Use ‘memory://’ to force the in-memory memory service.

Arguments

AGENT [¶](#cmdoption-adk-deploy-agent_engine-arg-AGENT "Link to this definition")

Required argument

#### cloud\_run [¶](\#adk-deploy-cloud-run "Link to this heading")

Deploys an agent to Cloud Run.

AGENT: The path to the agent source code folder.

Use ‘–’ to separate gcloud arguments from adk arguments.

Examples:

> adk deploy cloud\_run –project=\[project\] –region=\[region\] path/to/my\_agent
>
> adk deploy cloud\_run –project=\[project\] –region=\[region\] path/to/my\_agent
>
> – –no-allow-unauthenticated –min-instances=2

Usage

```
adk deploy cloud_run [OPTIONS] AGENT

```

Options

--project<project> [¶](#cmdoption-adk-deploy-cloud_run-project "Link to this definition")

Required. Google Cloud project to deploy the agent. When absent, default project from gcloud config is used.

--region<region> [¶](#cmdoption-adk-deploy-cloud_run-region "Link to this definition")

Required. Google Cloud region to deploy the agent. When absent, gcloud run deploy will prompt later.

--otel\_to\_cloud [¶](#cmdoption-adk-deploy-cloud_run-otel_to_cloud "Link to this definition")

Optional. Whether to enable OpenTelemetry export to GCP for Cloud Run deployments.

Default:

`False`

--trigger\_sources<trigger\_sources> [¶](#cmdoption-adk-deploy-cloud_run-trigger_sources "Link to this definition")

Optional. Comma-separated list of trigger sources to enable (e.g., ‘pubsub,eventarc’). Registers /trigger/\* endpoints for batch and event-driven agent invocations.

--trigger\_oidc\_audience<trigger\_oidc\_audience> [¶](#cmdoption-adk-deploy-cloud_run-trigger_oidc_audience "Link to this definition")

Optional. Expected audience for Google-signed OIDC bearer tokens on /apps/{app\_name}/trigger/\* endpoints.

--trigger\_oidc\_service\_accounts<trigger\_oidc\_service\_accounts> [¶](#cmdoption-adk-deploy-cloud_run-trigger_oidc_service_accounts "Link to this definition")

Optional. Comma-separated list of allowed service account emails for Google-signed OIDC tokens on /apps/{app\_name}/trigger/\* endpoints.

--with\_cloud\_run\_sandbox [¶](#cmdoption-adk-deploy-cloud_run-with_cloud_run_sandbox "Link to this definition")

Optional. Whether to enable the Cloud Run sandbox for code execution. Requires the ‘gcloud beta run deploy’ release track.

Default:

`False`

Optional. Additional local package paths (a file or directory) to stage and deploy alongside the agent, and make importable in the deployed image. A wheel (.whl), source archive (.tar.gz, .tgz, .zip), or a project directory (setup.py, or pyproject.toml declaring \[project\] or \[build-system\], without a root \_\_init\_\_.py) is installed with pip. Any other entry is placed at /app/<basename> and /app is added to PYTHONPATH, so a top-level name that matches an installed dependency will shadow it at runtime; pick distinct names. Repeatable.

--allow\_origins<allow\_origins> [¶](#cmdoption-adk-deploy-cloud_run-allow_origins "Link to this definition")

Optional. Origins to allow for CORS. Can be literal origins (e.g., ‘ [https://example.com](https://example.com)’) or regex patterns prefixed with ‘regex:’ (e.g., ‘regex:https://.\*.example.com’).

--a2a [¶](#cmdoption-adk-deploy-cloud_run-a2a "Link to this definition")

Optional. Whether to enable A2A endpoint.

Default:

`False`

--python\_version<python\_version> [¶](#cmdoption-adk-deploy-cloud_run-python_version "Link to this definition")

Optional. The Python version used in the container image (default: 3.11).

Default:

`'3.11'`

--adk\_version<adk\_version> [¶](#cmdoption-adk-deploy-cloud_run-adk_version "Link to this definition")

Optional. The ADK version used in deployment. (default: the version in the dev environment)

Default:

`'2.15.1'`

--log\_level<log\_level> [¶](#cmdoption-adk-deploy-cloud_run-log_level "Link to this definition")

Optional. Set the logging level

Options:

DEBUG \| INFO \| WARNING \| ERROR \| CRITICAL

--temp\_folder<temp\_folder> [¶](#cmdoption-adk-deploy-cloud_run-temp_folder "Link to this definition")

Optional. Temp folder for the generated source files (default: a timestamped folder in the system temp directory).

--with\_ui [¶](#cmdoption-adk-deploy-cloud_run-with_ui "Link to this definition")

Optional. Deploy ADK Web UI if set. (default: deploy ADK API server only)

Default:

`False`

--trace\_to\_cloud [¶](#cmdoption-adk-deploy-cloud_run-trace_to_cloud "Link to this definition")

Optional. Whether to enable cloud tracing for deployment.

Default:

`False`

--port<port> [¶](#cmdoption-adk-deploy-cloud_run-port "Link to this definition")

Optional. The port of the ADK API server (default: 8000).

--app\_name<app\_name> [¶](#cmdoption-adk-deploy-cloud_run-app_name "Link to this definition")

Optional. App name of the ADK API server (default: the folder name of the AGENT source code).

--provider-args<provider\_args> [¶](#cmdoption-adk-deploy-cloud_run-provider-args "Link to this definition")

Optional. Additional flags passed through to the provider’s deployment tool (e.g. gcloud or docker).

--env<env> [¶](#cmdoption-adk-deploy-cloud_run-env "Link to this definition")

Optional. Environment variables as multiple –env key=value pairs. –env GOOGLE\_GENAI\_USE\_ENTERPRISE=1

--service\_name<service\_name> [¶](#cmdoption-adk-deploy-cloud_run-service_name "Link to this definition")

Optional. The service name to use in target environment (default: ‘adk-default-service-name’).

--session\_service\_uri<session\_service\_uri> [¶](#cmdoption-adk-deploy-cloud_run-session_service_uri "Link to this definition")

Optional. The URI of the session service.
If set, ADK uses this service.

If unset, ADK automatically connects to Agent Platform Sessions when

an Agent Platform environment is detected. Otherwise, it chooses a

default session service (see –use\_local\_storage).

\- Use ‘agentengine://<agent\_engine>’ to connect to Agent Engine

sessions. <agent\_engine> can either be the full qualified resource

name ‘projects/abc/locations/us-central1/reasoningEngines/123’ or

the resource id ‘123’.

\- Use ‘memory://’ to run with the in-memory session service.

\- Use ‘sqlite://<path\_to\_sqlite\_file>’ to connect to a SQLite DB.

for supported database URIs.

--artifact\_service\_uri<artifact\_service\_uri> [¶](#cmdoption-adk-deploy-cloud_run-artifact_service_uri "Link to this definition")

Optional. The URI of the artifact service.
If set, ADK uses this service.

If unset, ADK chooses a default artifact service (see

–use\_local\_storage).

\- Use ‘gs://<bucket\_name>’ to connect to the GCS artifact service.

\- Use ‘memory://’ to force the in-memory artifact service.

\- Use ‘ [file:/](file:/)/<path>’ to store artifacts in a custom local directory.

--use\_local\_storage,--no\_use\_local\_storage [¶](#cmdoption-adk-deploy-cloud_run-use_local_storage "Link to this definition")

Optional. Whether to use local .adk storage when explicit service URIs are unset, and an Agent Platform environment is not detected. Cannot be combined with explicit service URIs. When the agents directory isn’t writable (common in Cloud Run/Kubernetes), ADK falls back to in-memory unless overridden by ADK\_FORCE\_LOCAL\_STORAGE=1 or ADK\_DISABLE\_LOCAL\_STORAGE=1.

Default:

`False`

--memory\_service\_uri<memory\_service\_uri> [¶](#cmdoption-adk-deploy-cloud_run-memory_service_uri "Link to this definition")

Optional. The URI of the memory service.
If set, ADK uses this service.

If unset, ADK automatically connects to Agent Platform Memory Bank

when an Agent Platform environment is detected. Otherwise, it uses

the default memory service.

\- Use ‘rag://<rag\_corpus\_id>’ to connect to Vertex AI Rag Memory Service.

\- Use ‘agentengine://<agent\_engine>’ to connect to Agent Engine

sessions. <agent\_engine> can either be the full qualified resource

name ‘projects/abc/locations/us-central1/reasoningEngines/123’ or

the resource id ‘123’.

\- Use ‘sqlite:///<relative\_path>’ / ‘sqlite:////<absolute\_path>’ to connect to SQLite memory service.

\- Use ‘memory://’ to force the in-memory memory service.

Arguments

AGENT [¶](#cmdoption-adk-deploy-cloud_run-arg-AGENT "Link to this definition")

Required argument

#### docker [¶](\#adk-deploy-docker "Link to this heading")

Deploys an agent to a local Docker container.

Usage

```
adk deploy docker [OPTIONS] AGENT

```

Options

--allow\_origins<allow\_origins> [¶](#cmdoption-adk-deploy-docker-allow_origins "Link to this definition")

Optional. Origins to allow for CORS. Can be literal origins (e.g., ‘ [https://example.com](https://example.com)’) or regex patterns prefixed with ‘regex:’ (e.g., ‘regex:https://.\*.example.com’).

--a2a [¶](#cmdoption-adk-deploy-docker-a2a "Link to this definition")

Optional. Whether to enable A2A endpoint.

Default:

`False`

--python\_version<python\_version> [¶](#cmdoption-adk-deploy-docker-python_version "Link to this definition")

Optional. The Python version used in the container image (default: 3.11).

Default:

`'3.11'`

--adk\_version<adk\_version> [¶](#cmdoption-adk-deploy-docker-adk_version "Link to this definition")

Optional. The ADK version used in deployment. (default: the version in the dev environment)

Default:

`'2.15.1'`

--log\_level<log\_level> [¶](#cmdoption-adk-deploy-docker-log_level "Link to this definition")

Optional. Set the logging level

Options:

DEBUG \| INFO \| WARNING \| ERROR \| CRITICAL

--temp\_folder<temp\_folder> [¶](#cmdoption-adk-deploy-docker-temp_folder "Link to this definition")

Optional. Temp folder for the generated source files (default: a timestamped folder in the system temp directory).

--with\_ui [¶](#cmdoption-adk-deploy-docker-with_ui "Link to this definition")

Optional. Deploy ADK Web UI if set. (default: deploy ADK API server only)

Default:

`False`

--trace\_to\_cloud [¶](#cmdoption-adk-deploy-docker-trace_to_cloud "Link to this definition")

Optional. Whether to enable cloud tracing for deployment.

Default:

`False`

--port<port> [¶](#cmdoption-adk-deploy-docker-port "Link to this definition")

Optional. The port of the ADK API server (default: 8000).

--app\_name<app\_name> [¶](#cmdoption-adk-deploy-docker-app_name "Link to this definition")

Optional. App name of the ADK API server (default: the folder name of the AGENT source code).

--provider-args<provider\_args> [¶](#cmdoption-adk-deploy-docker-provider-args "Link to this definition")

Optional. Additional flags passed through to the provider’s deployment tool (e.g. gcloud or docker).

--env<env> [¶](#cmdoption-adk-deploy-docker-env "Link to this definition")

Optional. Environment variables as multiple –env key=value pairs. –env GOOGLE\_GENAI\_USE\_ENTERPRISE=1

--service\_name<service\_name> [¶](#cmdoption-adk-deploy-docker-service_name "Link to this definition")

Optional. The service name to use in target environment (default: ‘adk-default-service-name’).

--session\_service\_uri<session\_service\_uri> [¶](#cmdoption-adk-deploy-docker-session_service_uri "Link to this definition")

Optional. The URI of the session service.
If set, ADK uses this service.

If unset, ADK automatically connects to Agent Platform Sessions when

an Agent Platform environment is detected. Otherwise, it chooses a

default session service (see –use\_local\_storage).

\- Use ‘agentengine://<agent\_engine>’ to connect to Agent Engine

sessions. <agent\_engine> can either be the full qualified resource

name ‘projects/abc/locations/us-central1/reasoningEngines/123’ or

the resource id ‘123’.

\- Use ‘memory://’ to run with the in-memory session service.

\- Use ‘sqlite://<path\_to\_sqlite\_file>’ to connect to a SQLite DB.

for supported database URIs.

--artifact\_service\_uri<artifact\_service\_uri> [¶](#cmdoption-adk-deploy-docker-artifact_service_uri "Link to this definition")

Optional. The URI of the artifact service.
If set, ADK uses this service.

If unset, ADK chooses a default artifact service (see

–use\_local\_storage).

\- Use ‘gs://<bucket\_name>’ to connect to the GCS artifact service.

\- Use ‘memory://’ to force the in-memory artifact service.

\- Use ‘ [file:/](file:/)/<path>’ to store artifacts in a custom local directory.

--use\_local\_storage,--no\_use\_local\_storage [¶](#cmdoption-adk-deploy-docker-use_local_storage "Link to this definition")

Optional. Whether to use local .adk storage when explicit service URIs are unset, and an Agent Platform environment is not detected. Cannot be combined with explicit service URIs. When the agents directory isn’t writable (common in Cloud Run/Kubernetes), ADK falls back to in-memory unless overridden by ADK\_FORCE\_LOCAL\_STORAGE=1 or ADK\_DISABLE\_LOCAL\_STORAGE=1.

Default:

`True`

--memory\_service\_uri<memory\_service\_uri> [¶](#cmdoption-adk-deploy-docker-memory_service_uri "Link to this definition")

Optional. The URI of the memory service.
If set, ADK uses this service.

If unset, ADK automatically connects to Agent Platform Memory Bank

when an Agent Platform environment is detected. Otherwise, it uses

the default memory service.

\- Use ‘rag://<rag\_corpus\_id>’ to connect to Vertex AI Rag Memory Service.

\- Use ‘agentengine://<agent\_engine>’ to connect to Agent Engine

sessions. <agent\_engine> can either be the full qualified resource

name ‘projects/abc/locations/us-central1/reasoningEngines/123’ or

the resource id ‘123’.

\- Use ‘sqlite:///<relative\_path>’ / ‘sqlite:////<absolute\_path>’ to connect to SQLite memory service.

\- Use ‘memory://’ to force the in-memory memory service.

Arguments

AGENT [¶](#cmdoption-adk-deploy-docker-arg-AGENT "Link to this definition")

Required argument

#### gke [¶](\#adk-deploy-gke "Link to this heading")

Deploys an agent to GKE.

AGENT: The path to the agent source code folder.

Example:

> adk deploy gke –project=\[project\] –region=\[region\]
>
> –cluster\_name=\[cluster\_name\] path/to/my\_agent

Usage

```
adk deploy gke [OPTIONS] AGENT

```

Options

--project<project> [¶](#cmdoption-adk-deploy-gke-project "Link to this definition")

Required. Google Cloud project to deploy the agent. When absent, default project from gcloud config is used.

--region<region> [¶](#cmdoption-adk-deploy-gke-region "Link to this definition")

Required. Google Cloud region to deploy the agent. When absent, gcloud run deploy will prompt later.

--cluster\_name<cluster\_name> [¶](#cmdoption-adk-deploy-gke-cluster_name "Link to this definition")

Required. The name of the GKE cluster.

--service\_name<service\_name> [¶](#cmdoption-adk-deploy-gke-service_name "Link to this definition")

Optional. The service name to use in GKE (default: ‘adk-default-service-name’).

--app\_name<app\_name> [¶](#cmdoption-adk-deploy-gke-app_name "Link to this definition")

Optional. App name of the ADK API server (default: the folder name of the AGENT source code).

--port<port> [¶](#cmdoption-adk-deploy-gke-port "Link to this definition")

Optional. The port of the ADK API server (default: 8000).

--trace\_to\_cloud [¶](#cmdoption-adk-deploy-gke-trace_to_cloud "Link to this definition")

Optional. Whether to enable Cloud Trace for GKE.

Default:

`False`

--otel\_to\_cloud [¶](#cmdoption-adk-deploy-gke-otel_to_cloud "Link to this definition")

Optional. Whether to enable OpenTelemetry for GKE.

Default:

`False`

--with\_ui [¶](#cmdoption-adk-deploy-gke-with_ui "Link to this definition")

Optional. Deploy ADK Web UI if set. (default: deploy ADK API server only). WARNING: The web UI is for development and testing only — do not use in production.

Default:

`False`

--log\_level<log\_level> [¶](#cmdoption-adk-deploy-gke-log_level "Link to this definition")

Optional. Set the logging level

Options:

DEBUG \| INFO \| WARNING \| ERROR \| CRITICAL

--service\_type<service\_type> [¶](#cmdoption-adk-deploy-gke-service_type "Link to this definition")

Optional. The Kubernetes Service type for the deployed agent. ClusterIP (default) keeps the service cluster-internal; use LoadBalancer to expose a public IP.

Default:

`'ClusterIP'`

Options:

ClusterIP \| LoadBalancer

--temp\_folder<temp\_folder> [¶](#cmdoption-adk-deploy-gke-temp_folder "Link to this definition")

Optional. Temp folder for the generated GKE source files (default: a timestamped folder in the system temp directory).

--adk\_version<adk\_version> [¶](#cmdoption-adk-deploy-gke-adk_version "Link to this definition")

Optional. The ADK version used in GKE deployment. (default: the version in the dev environment)

Default:

`'2.15.1'`

--python\_version<python\_version> [¶](#cmdoption-adk-deploy-gke-python_version "Link to this definition")

Optional. The Python version used in the container image (default: 3.11).

Default:

`'3.11'`

--trigger\_sources<trigger\_sources> [¶](#cmdoption-adk-deploy-gke-trigger_sources "Link to this definition")

Optional. Comma-separated list of trigger sources to enable (e.g., ‘pubsub,eventarc’). Registers /trigger/\* endpoints for batch and event-driven agent invocations.

--trigger\_oidc\_audience<trigger\_oidc\_audience> [¶](#cmdoption-adk-deploy-gke-trigger_oidc_audience "Link to this definition")

Optional. Expected audience for Google-signed OIDC bearer tokens on /apps/{app\_name}/trigger/\* endpoints.

--trigger\_oidc\_service\_accounts<trigger\_oidc\_service\_accounts> [¶](#cmdoption-adk-deploy-gke-trigger_oidc_service_accounts "Link to this definition")

Optional. Comma-separated list of allowed service account emails for Google-signed OIDC tokens on /apps/{app\_name}/trigger/\* endpoints.

Optional. Additional local package paths (a file or directory) to stage and deploy alongside the agent, and make importable in the deployed image. A wheel (.whl), source archive (.tar.gz, .tgz, .zip), or a project directory (setup.py, or pyproject.toml declaring \[project\] or \[build-system\], without a root \_\_init\_\_.py) is installed with pip. Any other entry is placed at /app/<basename> and /app is added to PYTHONPATH, so a top-level name that matches an installed dependency will shadow it at runtime; pick distinct names. Repeatable.

--session\_service\_uri<session\_service\_uri> [¶](#cmdoption-adk-deploy-gke-session_service_uri "Link to this definition")

Optional. The URI of the session service.
If set, ADK uses this service.

If unset, ADK automatically connects to Agent Platform Sessions when

an Agent Platform environment is detected. Otherwise, it chooses a

default session service (see –use\_local\_storage).

\- Use ‘agentengine://<agent\_engine>’ to connect to Agent Engine

sessions. <agent\_engine> can either be the full qualified resource

name ‘projects/abc/locations/us-central1/reasoningEngines/123’ or

the resource id ‘123’.

\- Use ‘memory://’ to run with the in-memory session service.

\- Use ‘sqlite://<path\_to\_sqlite\_file>’ to connect to a SQLite DB.

for supported database URIs.

--artifact\_service\_uri<artifact\_service\_uri> [¶](#cmdoption-adk-deploy-gke-artifact_service_uri "Link to this definition")

Optional. The URI of the artifact service.
If set, ADK uses this service.

If unset, ADK chooses a default artifact service (see

–use\_local\_storage).

\- Use ‘gs://<bucket\_name>’ to connect to the GCS artifact service.

\- Use ‘memory://’ to force the in-memory artifact service.

\- Use ‘ [file:/](file:/)/<path>’ to store artifacts in a custom local directory.

--use\_local\_storage,--no\_use\_local\_storage [¶](#cmdoption-adk-deploy-gke-use_local_storage "Link to this definition")

Optional. Whether to use local .adk storage when explicit service URIs are unset, and an Agent Platform environment is not detected. Cannot be combined with explicit service URIs. When the agents directory isn’t writable (common in Cloud Run/Kubernetes), ADK falls back to in-memory unless overridden by ADK\_FORCE\_LOCAL\_STORAGE=1 or ADK\_DISABLE\_LOCAL\_STORAGE=1.

Default:

`False`

--memory\_service\_uri<memory\_service\_uri> [¶](#cmdoption-adk-deploy-gke-memory_service_uri "Link to this definition")

Optional. The URI of the memory service.
If set, ADK uses this service.

If unset, ADK automatically connects to Agent Platform Memory Bank

when an Agent Platform environment is detected. Otherwise, it uses

the default memory service.

\- Use ‘rag://<rag\_corpus\_id>’ to connect to Vertex AI Rag Memory Service.

\- Use ‘agentengine://<agent\_engine>’ to connect to Agent Engine

sessions. <agent\_engine> can either be the full qualified resource

name ‘projects/abc/locations/us-central1/reasoningEngines/123’ or

the resource id ‘123’.

\- Use ‘sqlite:///<relative\_path>’ / ‘sqlite:////<absolute\_path>’ to connect to SQLite memory service.

\- Use ‘memory://’ to force the in-memory memory service.

Arguments

AGENT [¶](#cmdoption-adk-deploy-gke-arg-AGENT "Link to this definition")

Required argument

### [eval](\#id26) [¶](\#adk-eval "Link to this heading")

Evaluates an agent given the eval sets.

AGENT\_MODULE\_FILE\_PATH: The path to the agent folder, whose \_\_init\_\_.py
imports a module by the name “agent”. “agent” module contains a root\_agent.

EVAL\_SET\_FILE\_PATH\_OR\_ID: You can specify one or more eval set file paths or
eval set id.

Mixing of eval set file paths with eval set ids is not allowed.

_Eval Set File Path_
For each file, all evals will be run by default.

If you want to run only specific evals from an eval set, first create a comma
separated list of eval names and then add that as a suffix to the eval set
file name, demarcated by a :.

For example, we have sample\_eval\_set\_file.json file that has following the
eval cases:
sample\_eval\_set\_file.json:

> [\|](#id1)……. eval\_1
> [\|](#id3)……. eval\_2
> [\|](#id5)……. eval\_3
> [\|](#id7)……. eval\_4
> [\|](#id9)……. eval\_5

sample\_eval\_set\_file.json:eval\_1,eval\_2,eval\_3

This will only run eval\_1, eval\_2 and eval\_3 from sample\_eval\_set\_file.json.

_Eval Set ID_
For each eval set, all evals will be run by default.

If you want to run only specific evals from an eval set, first create a comma
separated list of eval names and then add that as a suffix to the eval set
file name, demarcated by a :.

For example, we have sample\_eval\_set\_id that has following the eval cases:
sample\_eval\_set\_id:

> [\|](#id11)……. eval\_1
> [\|](#id13)……. eval\_2
> [\|](#id15)……. eval\_3
> [\|](#id17)……. eval\_4
> [\|](#id19)……. eval\_5

If we did:

sample\_eval\_set\_id:eval\_1,eval\_2,eval\_3

This will only run eval\_1, eval\_2 and eval\_3 from sample\_eval\_set\_id.

CONFIG\_FILE\_PATH: The path to config file.

NUM\_RUNS: Number of times to run each eval case. Overrides
multi\_run\_config.num\_runs in the eval config; if neither is set, each eval
case runs once.

PARALLELISM: Maximum number of eval cases to run in parallel during inference
and metric evaluation. Overrides parallelism in the eval config; if neither is
set, defaults to 4.

PRINT\_DETAILED\_RESULTS: Prints detailed results on the console.

Usage

```
adk eval [OPTIONS] AGENT_MODULE_FILE_PATH [EVAL_SET_FILE_PATH_OR_ID]...

```

Options

--enable\_features<enable\_features> [¶](#cmdoption-adk-eval-enable_features "Link to this definition")

Optional. Comma-separated list of feature names to enable. This provides an alternative to environment variables for enabling experimental features. Example: –enable\_features=JSON\_SCHEMA\_FOR\_FUNC\_DECL,PROGRESSIVE\_SSE\_STREAMING

--disable\_features<disable\_features> [¶](#cmdoption-adk-eval-disable_features "Link to this definition")

Optional. Comma-separated list of feature names to disable. This provides an alternative to environment variables for disabling features. Example: –disable\_features=JSON\_SCHEMA\_FOR\_FUNC\_DECL,PROGRESSIVE\_SSE\_STREAMING

--config\_file\_path<config\_file\_path> [¶](#cmdoption-adk-eval-config_file_path "Link to this definition")

Optional. The path to config file.

--num\_runs<num\_runs> [¶](#cmdoption-adk-eval-num_runs "Link to this definition")

Optional. Number of times to run each eval case. Overrides multi\_run\_config.num\_runs in the eval config; if neither is set, each eval case runs once.

--parallelism<parallelism> [¶](#cmdoption-adk-eval-parallelism "Link to this definition")

Optional. Maximum number of eval cases to run in parallel during inference and metric evaluation. Overrides parallelism in the eval config; if neither is set, defaults to 4.

--print\_detailed\_results [¶](#cmdoption-adk-eval-print_detailed_results "Link to this definition")

Optional. Whether to print detailed results on console or not.

Default:

`False`

--eval\_storage\_uri<eval\_storage\_uri> [¶](#cmdoption-adk-eval-eval_storage_uri "Link to this definition")

Optional. The evals storage URI to store agent evals, supported URIs: gs://<bucket name> or file://<path>. When omitted, ADK\_EVAL\_STORAGE\_URI is used if set.

--log\_level<log\_level> [¶](#cmdoption-adk-eval-log_level "Link to this definition")

Optional. Set the logging level

Options:

DEBUG \| INFO \| WARNING \| ERROR \| CRITICAL

Arguments

AGENT\_MODULE\_FILE\_PATH [¶](#cmdoption-adk-eval-arg-AGENT_MODULE_FILE_PATH "Link to this definition")

Required argument

EVAL\_SET\_FILE\_PATH\_OR\_ID [¶](#cmdoption-adk-eval-arg-EVAL_SET_FILE_PATH_OR_ID "Link to this definition")

Optional argument(s)

### [eval\_set](\#id27) [¶](\#adk-eval-set "Link to this heading")

Manage Eval Sets.

Usage

```
adk eval_set [OPTIONS] COMMAND [ARGS]...

```

#### add\_eval\_case [¶](\#adk-eval-set-add-eval-case "Link to this heading")

Adds eval cases to the given eval set.

There are several ways that an eval case can be created, for now this method
only supports adding one using a conversation scenarios file.

If an eval case for the generated id already exists, then we skip adding it.

Usage

```
adk eval_set add_eval_case [OPTIONS] AGENT_MODULE_FILE_PATH EVAL_SET_ID

```

Options

--scenarios\_file<scenarios\_file> [¶](#cmdoption-adk-eval_set-add_eval_case-scenarios_file "Link to this definition")

**Required** A path to file containing JSON serialized ConversationScenarios.

--session\_input\_file<session\_input\_file> [¶](#cmdoption-adk-eval_set-add_eval_case-session_input_file "Link to this definition")

**Required** Path to session file containing SessionInput in JSON format.

--eval\_storage\_uri<eval\_storage\_uri> [¶](#cmdoption-adk-eval_set-add_eval_case-eval_storage_uri "Link to this definition")

Optional. The evals storage URI to store agent evals, supported URIs: gs://<bucket name> or file://<path>. When omitted, ADK\_EVAL\_STORAGE\_URI is used if set.

--log\_level<log\_level> [¶](#cmdoption-adk-eval_set-add_eval_case-log_level "Link to this definition")

Optional. Set the logging level

Options:

DEBUG \| INFO \| WARNING \| ERROR \| CRITICAL

Arguments

AGENT\_MODULE\_FILE\_PATH [¶](#cmdoption-adk-eval_set-add_eval_case-arg-AGENT_MODULE_FILE_PATH "Link to this definition")

Required argument

EVAL\_SET\_ID [¶](#cmdoption-adk-eval_set-add_eval_case-arg-EVAL_SET_ID "Link to this definition")

Required argument

#### create [¶](\#adk-eval-set-create "Link to this heading")

Creates an empty EvalSet given the agent\_module\_file\_path and eval\_set\_id.

Usage

```
adk eval_set create [OPTIONS] AGENT_MODULE_FILE_PATH EVAL_SET_ID

```

Options

--eval\_storage\_uri<eval\_storage\_uri> [¶](#cmdoption-adk-eval_set-create-eval_storage_uri "Link to this definition")

Optional. The evals storage URI to store agent evals, supported URIs: gs://<bucket name> or file://<path>. When omitted, ADK\_EVAL\_STORAGE\_URI is used if set.

--log\_level<log\_level> [¶](#cmdoption-adk-eval_set-create-log_level "Link to this definition")

Optional. Set the logging level

Options:

DEBUG \| INFO \| WARNING \| ERROR \| CRITICAL

Arguments

AGENT\_MODULE\_FILE\_PATH [¶](#cmdoption-adk-eval_set-create-arg-AGENT_MODULE_FILE_PATH "Link to this definition")

Required argument

EVAL\_SET\_ID [¶](#cmdoption-adk-eval_set-create-arg-EVAL_SET_ID "Link to this definition")

Required argument

#### generate\_eval\_cases [¶](\#adk-eval-set-generate-eval-cases "Link to this heading")

Generates eval cases dynamically and adds them to the given eval set.

Uses Vertex AI Eval SDK to generate conversation scenarios based on an
Agent’s info and definitions. It will automatically create the empty eval\_set
if it has not been created in advance.

Args:

agent\_module\_file\_path: The path to the agent folder.
eval\_set\_id: The id of the eval set to generate cases for.
user\_simulation\_config\_file: The path to the user simulation config file.
eval\_storage\_uri: The eval storage uri.
log\_level: The log level.

Usage

```
adk eval_set generate_eval_cases [OPTIONS] AGENT_MODULE_FILE_PATH EVAL_SET_ID

```

Options

--user\_simulation\_config\_file<user\_simulation\_config\_file> [¶](#cmdoption-adk-eval_set-generate_eval_cases-user_simulation_config_file "Link to this definition")

**Required** A path to file containing JSON serialized UserScenarioGenerationConfig dict.

--eval\_storage\_uri<eval\_storage\_uri> [¶](#cmdoption-adk-eval_set-generate_eval_cases-eval_storage_uri "Link to this definition")

Optional. The evals storage URI to store agent evals, supported URIs: gs://<bucket name> or file://<path>. When omitted, ADK\_EVAL\_STORAGE\_URI is used if set.

--log\_level<log\_level> [¶](#cmdoption-adk-eval_set-generate_eval_cases-log_level "Link to this definition")

Optional. Set the logging level

Options:

DEBUG \| INFO \| WARNING \| ERROR \| CRITICAL

Arguments

AGENT\_MODULE\_FILE\_PATH [¶](#cmdoption-adk-eval_set-generate_eval_cases-arg-AGENT_MODULE_FILE_PATH "Link to this definition")

Required argument

EVAL\_SET\_ID [¶](#cmdoption-adk-eval_set-generate_eval_cases-arg-EVAL_SET_ID "Link to this definition")

Required argument

### [generate\_agent\_card](\#id28) [¶](\#adk-generate-agent-card "Link to this heading")

Generates agent cards for all detected agents.

Usage

```
adk generate_agent_card [OPTIONS]

```

Options

--protocol<protocol> [¶](#cmdoption-adk-generate_agent_card-protocol "Link to this definition")

Protocol for the agent URL (default: http)

--host<host> [¶](#cmdoption-adk-generate_agent_card-host "Link to this definition")

Host for the agent URL (default: 127.0.0.1)

--port<port> [¶](#cmdoption-adk-generate_agent_card-port "Link to this definition")

Port for the agent URL (default: 8000)

--create-file [¶](#cmdoption-adk-generate_agent_card-create-file "Link to this definition")

Create agent.json file in each agent directory

### [migrate](\#id29) [¶](\#adk-migrate "Link to this heading")

ADK migration commands.

Usage

```
adk migrate [OPTIONS] COMMAND [ARGS]...

```

#### session [¶](\#adk-migrate-session "Link to this heading")

Migrates a session database to the latest schema version.

Usage

```
adk migrate session [OPTIONS]

```

Options

--source\_db\_url<source\_db\_url> [¶](#cmdoption-adk-migrate-session-source_db_url "Link to this definition")

**Required** SQLAlchemy URL of source database in database session service, e.g. sqlite:///source.db.

--dest\_db\_url<dest\_db\_url> [¶](#cmdoption-adk-migrate-session-dest_db_url "Link to this definition")

**Required** SQLAlchemy URL of destination database in database session service, e.g. sqlite:///dest.db.

--log\_level<log\_level> [¶](#cmdoption-adk-migrate-session-log_level "Link to this definition")

Optional. Set the logging level

Options:

DEBUG \| INFO \| WARNING \| ERROR \| CRITICAL

--allow-unsafe-unpickling,--allow\_unsafe\_unpickling [¶](#cmdoption-adk-migrate-session-allow-unsafe-unpickling "Link to this definition")

Optional. Allow unsafe pickle loading for trusted legacy session databases.

### [optimize](\#id30) [¶](\#adk-optimize "Link to this heading")

Optimizes the root agent instructions using the GEPA optimizer.

AGENT\_MODULE\_FILE\_PATH: The path to the agent folder, whose \_\_init\_\_.py
imports a module by the name “agent”. “agent” module contains a root\_agent.

SAMPLER\_CONFIG\_FILE\_PATH: The path to the config for the LocalEvalSampler,
which contains the eval config and the eval sets to use for training and
validation during optimization.

OPTIMIZER\_CONFIG\_FILE\_PATH: Optional. The path to the config for the
GEPARootAgentPromptOptimizer. If not provided, the default config will be
used.

PRINT\_DETAILED\_RESULTS: Optional. Enables printing detailed results exposed by
the GEPA optimizer to the console.

LOG\_LEVEL: Optional. Set the logging level.

Usage

```
adk optimize [OPTIONS] AGENT_MODULE_FILE_PATH

```

Options

--sampler\_config\_file\_path<sampler\_config\_file\_path> [¶](#cmdoption-adk-optimize-sampler_config_file_path "Link to this definition")

**Required** The path to the local eval sampler config file.

--optimizer\_config\_file\_path<optimizer\_config\_file\_path> [¶](#cmdoption-adk-optimize-optimizer_config_file_path "Link to this definition")

Optional. The path to the GEPA optimizer config file. If not provided, the default config will be used.

--print\_detailed\_results [¶](#cmdoption-adk-optimize-print_detailed_results "Link to this definition")

Optional. Set to enable detailed printing of GEPA optimization results to the console.

Default:

`False`

--log\_level<log\_level> [¶](#cmdoption-adk-optimize-log_level "Link to this definition")

Optional. Set the logging level

Default:

`'INFO'`

Options:

DEBUG \| INFO \| WARNING \| ERROR \| CRITICAL

Arguments

AGENT\_MODULE\_FILE\_PATH [¶](#cmdoption-adk-optimize-arg-AGENT_MODULE_FILE_PATH "Link to this definition")

Required argument

### [run](\#id31) [¶](\#adk-run "Link to this heading")

Runs an agent. If no query is provided, enters interactive mode.

AGENT: The path to the agent source code folder.
QUERY: Optional. The user message to send to the agent for a single-step run.

Example:

> adk run path/to/my\_agent
> adk run path/to/my\_agent “hello”

Usage

```
adk run [OPTIONS] AGENT [QUERY]

```

Options

--enable\_features<enable\_features> [¶](#cmdoption-adk-run-enable_features "Link to this definition")

Optional. Comma-separated list of feature names to enable. This provides an alternative to environment variables for enabling experimental features. Example: –enable\_features=JSON\_SCHEMA\_FOR\_FUNC\_DECL,PROGRESSIVE\_SSE\_STREAMING

--disable\_features<disable\_features> [¶](#cmdoption-adk-run-disable_features "Link to this definition")

Optional. Comma-separated list of feature names to disable. This provides an alternative to environment variables for disabling features. Example: –disable\_features=JSON\_SCHEMA\_FOR\_FUNC\_DECL,PROGRESSIVE\_SSE\_STREAMING

--session\_service\_uri<session\_service\_uri> [¶](#cmdoption-adk-run-session_service_uri "Link to this definition")

Optional. The URI of the session service.
If set, ADK uses this service.

If unset, ADK automatically connects to Agent Platform Sessions when

an Agent Platform environment is detected. Otherwise, it chooses a

default session service (see –use\_local\_storage).

\- Use ‘agentengine://<agent\_engine>’ to connect to Agent Engine

sessions. <agent\_engine> can either be the full qualified resource

name ‘projects/abc/locations/us-central1/reasoningEngines/123’ or

the resource id ‘123’.

\- Use ‘memory://’ to run with the in-memory session service.

\- Use ‘sqlite://<path\_to\_sqlite\_file>’ to connect to a SQLite DB.

for supported database URIs.

--artifact\_service\_uri<artifact\_service\_uri> [¶](#cmdoption-adk-run-artifact_service_uri "Link to this definition")

Optional. The URI of the artifact service.
If set, ADK uses this service.

If unset, ADK chooses a default artifact service (see

–use\_local\_storage).

\- Use ‘gs://<bucket\_name>’ to connect to the GCS artifact service.

\- Use ‘memory://’ to force the in-memory artifact service.

\- Use ‘ [file:/](file:/)/<path>’ to store artifacts in a custom local directory.

--use\_local\_storage,--no\_use\_local\_storage [¶](#cmdoption-adk-run-use_local_storage "Link to this definition")

Optional. Whether to use local .adk storage when explicit service URIs are unset, and an Agent Platform environment is not detected. Cannot be combined with explicit service URIs. When the agents directory isn’t writable (common in Cloud Run/Kubernetes), ADK falls back to in-memory unless overridden by ADK\_FORCE\_LOCAL\_STORAGE=1 or ADK\_DISABLE\_LOCAL\_STORAGE=1.

Default:

`True`

--memory\_service\_uri<memory\_service\_uri> [¶](#cmdoption-adk-run-memory_service_uri "Link to this definition")

Optional. The URI of the memory service.
If set, ADK uses this service.

If unset, ADK automatically connects to Agent Platform Memory Bank

when an Agent Platform environment is detected. Otherwise, it uses

the default memory service.

\- Use ‘rag://<rag\_corpus\_id>’ to connect to Vertex AI Rag Memory Service.

\- Use ‘agentengine://<agent\_engine>’ to connect to Agent Engine

sessions. <agent\_engine> can either be the full qualified resource

name ‘projects/abc/locations/us-central1/reasoningEngines/123’ or

the resource id ‘123’.

\- Use ‘sqlite:///<relative\_path>’ / ‘sqlite:////<absolute\_path>’ to connect to SQLite memory service.

\- Use ‘memory://’ to force the in-memory memory service.

-v,--verbose [¶](#cmdoption-adk-run-v "Link to this definition")

Enable verbose (DEBUG) logging. Shortcut for –log\_level DEBUG.

Default:

`False`

--log\_level<log\_level> [¶](#cmdoption-adk-run-log_level "Link to this definition")

Optional. Set the logging level

Options:

DEBUG \| INFO \| WARNING \| ERROR \| CRITICAL

--save\_session [¶](#cmdoption-adk-run-save_session "Link to this definition")

Optional. Whether to save the session to a json file on exit.

Default:

`False`

--session\_id<session\_id> [¶](#cmdoption-adk-run-session_id "Link to this definition")

Optional. The session ID to save the session to on exit when –save\_session is set to true. User will be prompted to enter a session ID if not set.

--replay<replay> [¶](#cmdoption-adk-run-replay "Link to this definition")

The json file that contains the initial state of the session and user queries. A new session will be created using this state. And user queries are run against the newly created session. Users cannot continue to interact with the agent.

--resume<resume> [¶](#cmdoption-adk-run-resume "Link to this definition")

The json file that contains a previously saved session (by –save\_session option). The previous session will be re-displayed. And user can continue to interact with the agent.

--state<state> [¶](#cmdoption-adk-run-state "Link to this definition")

Optional. Initial state for the run as a JSON string.

--state\_file<state\_file> [¶](#cmdoption-adk-run-state_file "Link to this definition")

Optional. Path to a JSON file containing initial state for the run.

--timeout<timeout> [¶](#cmdoption-adk-run-timeout "Link to this definition")

Optional. Timeout for a single turn or query (e.g., 30s, 5m).

--in\_memory [¶](#cmdoption-adk-run-in_memory "Link to this definition")

Optional. Do not persist session data (use in-memory storage).

--jsonl [¶](#cmdoption-adk-run-jsonl "Link to this definition")

Optional. Output structured JSONL instead of human-readable text.

--default\_llm\_model<default\_llm\_model> [¶](#cmdoption-adk-run-default_llm_model "Link to this definition")

Optional. Sets the default LLM model used when the agent does not set a model explicitly.

--reload\_agents [¶](#cmdoption-adk-run-reload_agents "Link to this definition")

Optional. Watch the agent folder for .py/.yaml/.yml changes and hot-reload the agent in interactive mode.

Arguments

AGENT [¶](#cmdoption-adk-run-arg-AGENT "Link to this definition")

Required argument

QUERY [¶](#cmdoption-adk-run-arg-QUERY "Link to this definition")

Optional argument

### [telemetry](\#id32) [¶](\#adk-telemetry "Link to this heading")

Manage telemetry settings.

Usage

```
adk telemetry [OPTIONS] COMMAND [ARGS]...

```

#### disable [¶](\#adk-telemetry-disable "Link to this heading")

Disable telemetry collection.

Usage

```
adk telemetry disable [OPTIONS]

```

#### enable [¶](\#adk-telemetry-enable "Link to this heading")

Enable telemetry collection.

Usage

```
adk telemetry enable [OPTIONS]

```

#### status [¶](\#adk-telemetry-status "Link to this heading")

Show telemetry collection status.

Usage

```
adk telemetry status [OPTIONS]

```

### [test](\#id33) [¶](\#adk-test "Link to this heading")

Runs pytest on agent test JSON files under the specified folder.

FOLDER: The path to the folder containing agents and tests.
Defaults to the current directory if not specified.

Example:

adk test path/to/agents

Usage

```
adk test [OPTIONS] [FOLDER]

```

Options

--rebuild [¶](#cmdoption-adk-test-rebuild "Link to this definition")

Rebuild test files by running the real agent with user messages.

Arguments

FOLDER [¶](#cmdoption-adk-test-arg-FOLDER "Link to this definition")

Optional argument

### [web](\#id34) [¶](\#adk-web "Link to this heading")

Starts a FastAPI server with Web UI for agents.

AGENTS\_DIR: The directory of agents (where each subdirectory is a single
agent containing agent.py, \_\_init\_\_.py, or root\_agent.yaml) or a path
pointing directly to a single agent folder.

This server is intended for local development. Its endpoints are
unauthenticated, so run it on a trusted network only and do not expose it to
untrusted or public networks.

Example:

> adk web –session\_service\_uri=\[uri\] –port=\[port\] path/to/agents\_dir

Usage

```
adk web [OPTIONS] [AGENTS_DIR]

```

Options

--enable\_features<enable\_features> [¶](#cmdoption-adk-web-enable_features "Link to this definition")

Optional. Comma-separated list of feature names to enable. This provides an alternative to environment variables for enabling experimental features. Example: –enable\_features=JSON\_SCHEMA\_FOR\_FUNC\_DECL,PROGRESSIVE\_SSE\_STREAMING

--disable\_features<disable\_features> [¶](#cmdoption-adk-web-disable_features "Link to this definition")

Optional. Comma-separated list of feature names to disable. This provides an alternative to environment variables for disabling features. Example: –disable\_features=JSON\_SCHEMA\_FOR\_FUNC\_DECL,PROGRESSIVE\_SSE\_STREAMING

--host<host> [¶](#cmdoption-adk-web-host "Link to this definition")

Optional. The binding host of the server

Default:

`'127.0.0.1'`

--port<port> [¶](#cmdoption-adk-web-port "Link to this definition")

Optional. The port of the server

--allow\_origins<allow\_origins> [¶](#cmdoption-adk-web-allow_origins "Link to this definition")

Optional. Origins to allow for CORS. Can be literal origins (e.g., ‘ [https://example.com](https://example.com)’) or regex patterns prefixed with ‘regex:’ (e.g., ‘regex:https://.\*.example.com’).

--trace\_to\_cloud [¶](#cmdoption-adk-web-trace_to_cloud "Link to this definition")

Optional. Whether to enable cloud trace for telemetry.

Default:

`False`

--otel\_to\_cloud [¶](#cmdoption-adk-web-otel_to_cloud "Link to this definition")

Optional. Whether to write OTel data to Google Cloud Observability services - Cloud Trace and Cloud Logging.

Default:

`False`

--reload,--no-reload [¶](#cmdoption-adk-web-reload "Link to this definition")

Optional. Whether to enable auto reload for server. Not supported for Cloud Run.

--a2a [¶](#cmdoption-adk-web-a2a "Link to this definition")

Optional. Whether to enable A2A endpoint.

Default:

`False`

--reload\_agents [¶](#cmdoption-adk-web-reload_agents "Link to this definition")

Optional. Whether to enable live reload for agents changes.

Default:

`False`

--eval\_storage\_uri<eval\_storage\_uri> [¶](#cmdoption-adk-web-eval_storage_uri "Link to this definition")

Optional. The evals storage URI to store agent evals, supported URIs: gs://<bucket name> or file://<path>. When omitted, ADK\_EVAL\_STORAGE\_URI is used if set.

Optional. Comma-separated list of extra plugin classes or instances to enable (e.g., my.module.MyPluginClass or my.module.my\_plugin\_instance).

--url\_prefix<url\_prefix> [¶](#cmdoption-adk-web-url_prefix "Link to this definition")

Optional. URL path prefix when the application is mounted behind a reverse proxy or API gateway (e.g., ‘/api/v1’, ‘/adk’). This ensures generated URLs and redirects work correctly when the app is not served at the root path. Must start with ‘/’ if provided.

--avatar\_config<avatar\_config> [¶](#cmdoption-adk-web-avatar_config "Link to this definition")

Optional. AvatarConfig as an inline JSON object or a path to a JSON file. Applied only to /run\_live sessions whose client requests video output (modalities=VIDEO); other live sessions ignore it. If unset, video sessions use the pre-built ‘Kai’ avatar.

--max\_llm\_calls<max\_llm\_calls> [¶](#cmdoption-adk-web-max_llm_calls "Link to this definition")

Optional. Maximum number of LLM calls allowed for each agent run. Values less than or equal to zero disable the limit.

--trigger\_sources<trigger\_sources> [¶](#cmdoption-adk-web-trigger_sources "Link to this definition")

Optional. Comma-separated list of trigger sources to enable (e.g., ‘pubsub,eventarc’). Registers /apps/{app\_name}/trigger/\* endpoints for batch and event-driven agent invocations.

--trigger\_oidc\_audience<trigger\_oidc\_audience> [¶](#cmdoption-adk-web-trigger_oidc_audience "Link to this definition")

Optional. Expected audience for Google-signed OIDC bearer tokens on /apps/{app\_name}/trigger/\* endpoints. When set, requests without a valid token matching this audience are rejected with 401.

--trigger\_oidc\_service\_accounts<trigger\_oidc\_service\_accounts> [¶](#cmdoption-adk-web-trigger_oidc_service_accounts "Link to this definition")

Optional. Comma-separated list of allowed service account emails for Google-signed OIDC tokens on /apps/{app\_name}/trigger/\* endpoints. Requires –trigger\_oidc\_audience.

-v,--verbose [¶](#cmdoption-adk-web-v "Link to this definition")

Enable verbose (DEBUG) logging. Shortcut for –log\_level DEBUG.

Default:

`False`

--log\_level<log\_level> [¶](#cmdoption-adk-web-log_level "Link to this definition")

Optional. Set the logging level

Options:

DEBUG \| INFO \| WARNING \| ERROR \| CRITICAL

--logo-text<logo\_text> [¶](#cmdoption-adk-web-logo-text "Link to this definition")

Optional. The text to display in the logo of the web UI.

--logo-image-url<logo\_image\_url> [¶](#cmdoption-adk-web-logo-image-url "Link to this definition")

Optional. The URL of the image to display in the logo of the web UI.

--session\_service\_uri<session\_service\_uri> [¶](#cmdoption-adk-web-session_service_uri "Link to this definition")

Optional. The URI of the session service.
If set, ADK uses this service.

If unset, ADK automatically connects to Agent Platform Sessions when

an Agent Platform environment is detected. Otherwise, it chooses a

default session service (see –use\_local\_storage).

\- Use ‘agentengine://<agent\_engine>’ to connect to Agent Engine

sessions. <agent\_engine> can either be the full qualified resource

name ‘projects/abc/locations/us-central1/reasoningEngines/123’ or

the resource id ‘123’.

\- Use ‘memory://’ to run with the in-memory session service.

\- Use ‘sqlite://<path\_to\_sqlite\_file>’ to connect to a SQLite DB.

for supported database URIs.

--artifact\_service\_uri<artifact\_service\_uri> [¶](#cmdoption-adk-web-artifact_service_uri "Link to this definition")

Optional. The URI of the artifact service.
If set, ADK uses this service.

If unset, ADK chooses a default artifact service (see

–use\_local\_storage).

\- Use ‘gs://<bucket\_name>’ to connect to the GCS artifact service.

\- Use ‘memory://’ to force the in-memory artifact service.

\- Use ‘ [file:/](file:/)/<path>’ to store artifacts in a custom local directory.

--use\_local\_storage,--no\_use\_local\_storage [¶](#cmdoption-adk-web-use_local_storage "Link to this definition")

Optional. Whether to use local .adk storage when explicit service URIs are unset, and an Agent Platform environment is not detected. Cannot be combined with explicit service URIs. When the agents directory isn’t writable (common in Cloud Run/Kubernetes), ADK falls back to in-memory unless overridden by ADK\_FORCE\_LOCAL\_STORAGE=1 or ADK\_DISABLE\_LOCAL\_STORAGE=1.

Default:

`True`

--memory\_service\_uri<memory\_service\_uri> [¶](#cmdoption-adk-web-memory_service_uri "Link to this definition")

Optional. The URI of the memory service.
If set, ADK uses this service.

If unset, ADK automatically connects to Agent Platform Memory Bank

when an Agent Platform environment is detected. Otherwise, it uses

the default memory service.

\- Use ‘rag://<rag\_corpus\_id>’ to connect to Vertex AI Rag Memory Service.

\- Use ‘agentengine://<agent\_engine>’ to connect to Agent Engine

sessions. <agent\_engine> can either be the full qualified resource

name ‘projects/abc/locations/us-central1/reasoningEngines/123’ or

the resource id ‘123’.

\- Use ‘sqlite:///<relative\_path>’ / ‘sqlite:////<absolute\_path>’ to connect to SQLite memory service.

\- Use ‘memory://’ to force the in-memory memory service.

--default\_llm\_model<default\_llm\_model> [¶](#cmdoption-adk-web-default_llm_model "Link to this definition")

Optional. Sets the default LLM model used when the agent does not set a model explicitly.

Arguments

AGENTS\_DIR [¶](#cmdoption-adk-web-arg-AGENTS_DIR "Link to this definition")

Optional argument