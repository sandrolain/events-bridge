---
url: https://adk.dev/get-started/google-cloud/
title: "Google Cloud - Agent Development Kit (ADK)Agent Development Kit (ADK)"
saved_at: "2026-12-01T06:42:17Z"
description: Build powerful multi-agent systems with Agent Development Kit (ADK)
---

# Google Cloud - Agent Development Kit (ADK)Agent Development Kit (ADK)

[Edit this page on GitHub](https://github.com/google/adk-docs/edit/main/docs/get-started/google-cloud.md "Edit this page on GitHub") [View this page as Markdown](https://adk.dev/get-started/google-cloud/index.md "View this page as Markdown")

## Connect to Google Cloud and Agent Platform [¶](\#connect-to-google-cloud-and-agent-platform "Permanent link")

This guide explains how to connect and authenticate your ADK agents with
Google Cloud Platform (GCP) services, models running on Google Cloud Agent
Platform, and Agent Platform services.

## Setup Google Cloud Agent Platform [¶](\#setup-google-cloud-agent-platform "Permanent link")

Before attempting to connect an agent with Google Cloud or Agent Platform
services, make sure you have completed the following prerequisites:

- Google Cloud Project with the **Agent Platform API** ( `aiplatform.googleapis.com`) enabled.
- Install the [gcloud CLI](https://cloud.google.com/sdk/docs/install) tool.

## Google Cloud authentication options [¶](\#google-cloud-authentication-options "Permanent link")

You have a few options for authentication when connecting your ADK agent to Google Cloud,
as described in the table below.

| Method | Best Used For | Authentication Mechanism | Environment |
| --- | --- | --- | --- |
| [**User Credentials**](#user-credentials) | Local development and testing | Application Default Credentials via `gcloud` | Local workstation |
| [**Service Account**](#service-account) | Production deployment and CI/CD | Google IAM Service Account Key / Workload Identity | Google Cloud (Agent Runtime, Cloud Run, GKE) or external servers |
| [**Express Mode**](#express-mode) | Rapid prototyping and testing | API Key | Local or cloud environments |
| [**Agent Identity**](https://adk.dev/integrations/agent-identity) | Production deployment and CI/CD | Google IAM Service Account Key / Workload Identity | Google Cloud (Agent Runtime, Cloud Run, GKE) |

Warning: Protect your credentials

User credentials, service account credentials, and API keys are highly sensitive. Never commit
credential files or keys directly to your codebase. Whenever possible use secure secret
managers such as
[Google Cloud Agent Identity](https://adk.dev/integrations/agent-identity/),
[Google Cloud Secret Manager](https://cloud.google.com/security/products/secret-manager)
or other similar products.

### User credentials for local development [¶](\#user-credentials "Permanent link")

Connect to Google Cloud with user credentials authentication method working with
local development environments.

1. Authenticate your local workstation using Application Default Credentials
    (ADC) _before_ running your ADK agent application:

```
gcloud auth application-default login

```

2. Set your environment variables to enable Agent Platform and specify your
    project details:

.env fileTerminal

```
# Add to ADK code project but NOT source control
GOOGLE_GENAI_USE_ENTERPRISE=TRUE
GOOGLE_CLOUD_PROJECT=your-project-id
GOOGLE_CLOUD_LOCATION=cloud-location   # example: us-central1

```

```
export GOOGLE_GENAI_USE_ENTERPRISE=TRUE
export GOOGLE_CLOUD_PROJECT="your-project-id"
export GOOGLE_CLOUD_LOCATION="cloud-location"   # example: us-central1

```

`GOOGLE_GENAI_USE_ENTERPRISE` was previously `GOOGLE_GENAI_USE_VERTEXAI`

These variable names are equivalent and do the same thing.
If you set `GOOGLE_GENAI_USE_ENTERPRISE` and your agent
does not connect to Agent Platform, you're on an older ADK version. Use
`GOOGLE_GENAI_USE_VERTEXAI` instead, or update to a newer version of ADK.

### Service account for production [¶](\#service-account "Permanent link")

When deploying to secure hosted environments, use a service account for
connection authentication:

1. Create a [Service Account](https://docs.cloud.google.com/iam/docs/service-account-overview)
    and grant it the `Agent Platform User` role.
2. Provide the credentials to your agent application according to your
    deployment strategy:
   - **Deployed on Google Cloud (Agent Runtime, Cloud Run, GKE):**
      The environment automatically provides the credentials. No key file
      configuration is necessary.
   - **Running externally:** Generate a
      [service account key file](https://cloud.google.com/iam/docs/keys-create-delete#console)
      ( `.json`) and configure the `GOOGLE_APPLICATION_CREDENTIALS`
      environment variable:

     ```
     export GOOGLE_APPLICATION_CREDENTIALS="/path/to/your/service-account-key.json"

     ```

Workload Identity option

Instead of the key file, you can also authenticate the service account using
[Workload Identity](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/workload-identity).

### Agent Platform express mode for testing [¶](\#express-mode "Permanent link")

Express Mode offers a simplified, API-key-based setup for prototyping without full gcloud authentication.

1. Sign up for [express mode](https://console.cloud.google.com/expressmode) to get an API key.
2. Set the following environment variables:

.env fileTerminal

```
# Add to ADK code project but NOT source control
GOOGLE_GENAI_USE_ENTERPRISE=TRUE
GOOGLE_GENAI_API_KEY=PASTE_YOUR_ACTUAL_EXPRESS_MODE_API_KEY_HERE

```

```
export GOOGLE_GENAI_USE_ENTERPRISE=TRUE
export GOOGLE_GENAI_API_KEY="PASTE_YOUR_EXPRESS_MODE_API_KEY_HERE"

```

## Google Cloud hosted models [¶](\#google-cloud-hosted-models "Permanent link")

Google Cloud Agent Platform hosts a wide array of AI models you can connect to
your ADK agents, including Gemini models, third-party AI models, open weight
models, and models custom-tuned for your organization. Once you have connected
your ADK agent to Google Cloud and Agent Platform, you have access to AI models
to fit your application requirements. Check out these resources to explore and
find the model that's right for your project:

- Get more information about using [Gemini models](agents-models-google-gemini.md)
with ADK agents.
- Explore third party and custom model options in
[Agent Platform hosted models](agents-models-agent-platform.md)
for use with ADK agents.
- Find available models and model IDs from Google Cloud in the
[Agent Platform](https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/google-models)
documentation.

## Additional Google Cloud services connections [¶](\#additional-google-cloud-services-connections "Permanent link")

Many Google Cloud services provide ADK integrations with authentication helpers
for accessing GCP APIs or resources with an ADK agent. For more information,
see the following pages:

- [Google Cloud Application Integration](https://adk.dev/integrations/application-integration/)
- [BigQuery Toolset](https://adk.dev/integrations/bigquery/)
- [BigQuery Agent Analytics](https://adk.dev/integrations/bigquery-agent-analytics/)
- [Data Agent](https://adk.dev/integrations/data-agent/)
- [Model Armor](https://adk.dev/integrations/model-armor/)