---
kind: index
summary: Generated knowledge index of context documents grouped by relevance tier
_generated: auto
---

## context — Knowledge Index

_Managed by `sdt context reindex`. Each row lists the file and its frontmatter `summary`._

## Objectives

### config-test-fixture-correction

- [[analysis/20261127-153401-configuration-test-fixture-correction.md]] — Investigate the configuration test that uses obsolete singular runner/target fields and may pass without asserting runner environment overrides.
- [[plan/20261127-154050-repair-configuration-fixtures-and-require-the-current-contract.md]] — Repair configuration test fixtures to use the current source+runners schema and require non-skippable assertions, without changing production loader behavior.

### estensione-test-e2e-pipeline

- [[analysis/20261203-134817-estendere-i-test-end-to-end-delle-pipeline-events-bridge.md]] — Valuta il valore di E2E oltre il workspace, con priorità per risposte applicative, settlement del broker e scritture osservabili a destinazione.
- [[plan/20261203-140350-consolidare-i-test-e2e-degli-eventi-ed-estenderli-a-postgresql-e-kafka.md]] — Registra la suite HTTP, NATS Core e JetStream verificata e pianifica i flussi E2E di persistenza PostgreSQL e settlement Kafka.

### filesystem-connector

- [[plan/20261204-064226-integrare-il-connettore-filesystem-ufficiale.md]] — Pianifica pubblicazione atomica di directory, watcher locale con aggregazione e rate limit e migrazione della demo al connettore ufficiale.

### generalized-event-service

- [[analysis/20261127-065214-generalized-event-service-review.md]] — Information-only, evidence-based review of Events Bridge utility, architecture, and performance opportunities as a generalized event-processing service.
- [[analysis/20261127-065315-event-processing-performance-review.md]] — Information-only review of throughput paths, candidate costs, missing performance evidence, and a measurement-first approach.
- [[analysis/20261127-065315-event-service-utility-and-architecture.md]] — Information-only assessment of the service pipeline, plugin model, missing capabilities, and the simplest useful general-purpose scope.
- [[plan/20261127-091202-event-processing-performance-baseline.md]] — Create a reproducible core performance baseline and identify measured bottlenecks while preserving ordering and delivery behavior.
- [[tasks/20261127-095337-event-processing-performance-baseline-benchmark.md]] — Implement and validate the test-only bridge benchmark.

### generic-event-payload-runners

- [[analysis/20261201-215732-source-agnostic-payload-workspaces-for-file-based-runners.md]] — Define and implement payload-first virtual workspaces for file-based runners across event sources, with optional Git snapshots.
- [[plan/20261201-220049-implement-source-agnostic-payload-workspaces-for-file-based-runners.md]] — Extend ACP and ADK workspaces to all source events, expose mutable binary payload through virtual tools, preserve optional Git snapshots, and validate propagation.

### indexed-runner-env-overrides

- [[analysis/20261129-192523-indexed-runner-environment-overrides.md]] — Koanf maps indexed runner environment variables into a map that replaces the configured runner slice, losing order and values. Investigate and support indexed overrides without changing the configured pipeline shape.
- [[plan/20261129-192721-support-indexed-runner-environment-overrides.md]] — Apply indexed EB_RUNNERS environment values to existing runner entries while preserving the ordered slice, with explicit invalid-index errors and loader tests.

### mongo-driver-v2-migration

- [[analysis/20261128-133510-mongodb-go-driver-v2-migration-compatibility.md]] — Compatibility is verified for MongoDB Go Driver v2.10.1 and the migration is authorized. The plan covers connector API updates and test validation, including a pre-existing integration compilation blocker.
- [[plan/20261128-134623-mongodb-driver-v2-migration.md]] — Migrate the MongoDB connector and tests to Go driver v2.10.1 while preserving behavior. Validate compatibility with unit/integration coverage and the project delivery gates.

### pipeline-filesystem-handoff

- [[analysis/20261202-204240-contratto-di-propagazione-del-filesystem-tra-runner.md]] — Decisione di propagare l’intero stato del messaggio tra runner e riscontri su sorgenti, Git, bind mount Docker e coerenza del payload.
- [[plan/20261202-215129-workspace-condiviso-tra-runner-con-git-docker-e-http.md]] — Piano di implementazione del passaggio dello stato completo tra runner, con import Git, bind mount Docker, invio HTTP dei file e compatibilità del payload ACP e ADK.

### plugin-liveness

- [[analysis/20261129-200929-plugin-liveness-checks.md]] — Defines periodic status monitoring for managed gRPC plugin processes while preserving startup readiness gating and continuing after periodic failures.
- [[plan/20261129-201231-plugin-liveness-checks.md]] — Bound managed gRPC plugin status checks by lifecycle and timeout, report unhealthy periodic status without stopping the service, and document the contract.

### plugin-message-ack-nak

- [[analysis/20261127-165240-plugin-source-ack-nak-propagation.md]] — Accepted unary ACK/NAK contract for the two in-tree plugin servers; external plugin upgrades remain a deployment prerequisite outside this plan.
- [[plan/20261127-171228-plugin-source-ack-nak-propagation.md]] — Implement unary plugin source ACK/NAK RPCs with UUID correlation, optional reply data, configured deadlines, and the agreed global ACK-error behavior.

### runner-cancellation

- [[plan/20261129-110221-runner-cancellation-propagation.md]] — Propagates bridge cancellation through the public runner contract and built-in connectors while preserving configured operation deadlines and settlement behavior.
- [[tasks/20261129-110229-runner-cancellation-propagation.md]] — Task checklist for phase 1

### sdt-daily-change-log-support

- [[analysis/20261129-200031-sdt-support-for-daily-change-logs.md]] — Evaluates whether the daily context/changes/YYYY-MM-DD.md convention has a supported SDT workflow or warrants a first-class document type.

### source-settlement-hardening

- [[analysis/20261127-203203-source-runner-settlement-boundaries.md]] — Analyzes no-op source settlement and runner settlement authority; records the accepted breaking runner boundary and capability-warning policy.
- [[analysis/20261128-133356-nats-request-mode-reply-contract.md]] — NATS request mode is an inbound responder; the selected contract defines original-subject replies, one-way input, generic failures, and no unused timeout.
- [[plan/20261127-204714-make-source-settlement-bridge-owned.md]] — Separates the runner input from source settlement and reports source ACK/NAK/reply capability without promising redelivery semantics.
- [[plan/20261129-155244-implement-nats-request-responder-contract.md]] — Implements NATS request mode as an inbound responder using the original Reply subject, one-way handling, generic failure replies, and no unused request timeout.

### workspace-and-agent-integration

- [[analysis/20261201-061953-workspace-propagation-and-agent-integration.md]] — Audits filesystem-apis against main and proposes an attempt-scoped workspace with explicit artifact handoff and a constrained agent pilot.
- [[analysis/20261201-090959-secure-acp-filesystem-access-and-process-isolation.md]] — Compare ACP callback mediation, OpenCode MCP/policy controls and OS-level sandbox options. Recommend a layered path for the active workspace integration without selecting the deployment runtime.
- [[plan/20261201-063959-implement-attempt-workspaces-and-agent-backends.md]] — Implement an attempt-scoped filesystem workspace, then qualify an ACP Codex pilot and ADK API backend through the same file-operation policy.

### workspace-compose-e2e

- [[analysis/20261203-095501-ambiente-docker-compose-per-i-test-e2e-del-workspace.md]] — Inventario dei test esistenti e requisiti per uno stack E2E riproducibile con Git, Docker e ricezione HTTP.
- [[plan/20261203-095604-integrare-i-test-e2e-del-workspace-con-docker-compose.md]] — Piano per fixture Git e HTTP isolate, avvio del bridge con plugin reali e verifica di pipeline, regressioni e cleanup.

### workspace-handoff-regressions

- [[plan/20261203-085448-correzioni-al-workspace-condiviso-dopo-la-verifica-di-luna.md]] — Piano correttivo per i cinque rilievi sul commit 69a07e8, con regressioni su mappatura e validazione Git, patch, payload e permessi.

## Important

- [[analysis/20261202-201957-verifica-del-supporto-a-eventi-e-filesystem-virtuali.md]] — Verifica dei cinque requisiti su source, riferimenti Git e runner. Esito parziale con una regressione nella composizione dei runner.
- [[analysis/20261202-203419-prototipo-filesystem-apis-e-bind-mount-docker.md]] — Verifica del runner Docker storico, del montaggio della copia del filesystem del messaggio e del ritorno selettivo degli artefatti.
- [[analysis/20261203-082518-verifica-indipendente-del-workspace-condiviso-implementato-da-luna.md]] — Revisione del commit 69a07e8, riscontri sulle pipeline Docker e discrepanze rispetto alla propagazione di file e payload.
- [[analysis/20261203-094456-verifica-indipendente-delle-correzioni-di-luna-al-workspace-condiviso.md]] — Verifica delle cinque correzioni, delle pipeline reali su Colima e del conflitto residuo tra workspace neutro e mappatura Git configurata.
- [[analysis/20261203-115505-verifica-indipendente-della-suite-workspace-e2e-su-docker-compose.md]] — Verifica del task E2E, della copertura della precedenza Git e del teardown dopo interruzione, con esiti su Colima.
- [[analysis/20261204-062304-pubblicazione-atomica-di-directory-come-connettore-ufficiale.md]] — Valuta un runner filesystem per pubblicare directory del workspace come release atomiche e definisce confini, packaging e prove per integrarlo.
- [[analysis/20261204-062842-runner-e-source-filesystem-per-pipeline-locali.md]] — Confronta il prototipo filesystem-apis con la pubblicazione persistente e valuta un watcher locale e una inbox di file.
- [[analysis/20261204-063339-connettore-ftp-per-trasferimento-file.md]] — Valuta compatibilità FTP, FTPS e SFTP per ricevere o consegnare file quando il sistema esterno non supporta POST HTTP multipart.
- [[research/20261201-090828-acp-filesystem-mediation-and-process-sandbox-options.md]] — Primary-source research compares ACP v1/v2 file access, OpenCode permission controls, and macOS/Linux process sandbox mechanisms. It identifies a layered route for preserving per-call workspace policy.
- [[briefing/onboarding.md]] — Onboarding guide to the repository architecture, contribution rules, and reproducible project commands.
## Medium

- [[plan/20261127-062932-consolidating-project-instructions.md]] — Move and refine the Go project guidance into AGENTS.md while keeping one authoritative instruction source.
- [[plan/20261203-213225-esempio-deployment-statico-git-caddy.md]] — Esempio Compose end-to-end: push di un sito su Gitea, build via Events Bridge, pubblicazione atomica di dist su volume condiviso e serving con Caddy.
- [[plan/20261204-072631-estendere-il-gate-sdt-ai-controlli-richiesti.md]] — Aggiunge lint, gosec e govulncheck al gate SDT e registra una revisione mensile delle dipendenze.
- [[notes/20261129-114523-lessons.md]] — A reusable lesson on compiling tagged integration test packages after shared API changes.
- [[notes/20261201-162205-implement-attempt-workspaces-and-agent-backends-workflow-self-assessment.md]] — Self-assessment for closing the workspace and agent backend plan, including ACP local mode and delivery checks.
- [[questions/20261128-133528-nats-request-mode-contract.md]] — The user selected inbound responder semantics for NATS request mode, including success, failure, and one-way handling.
- [[questions/20261201-071648-workspace-snapshot-input-contract.md]] — Decide how each message identifies the configured local repository and exact commit to materialize before an agent runner.
- [[questions/20261201-081623-acp-adapter-selection-and-sandbox-contract.md]] — ACP adapter identity and its isolation guarantees are required before the ACP process can be qualified.
- [[prompts/20261201-090230-evaluate-acp-filesystem-mediation-and-process-sandbox-options.md]] — Collect primary-source evidence on ACP client filesystem callbacks, OpenCode permission controls, and OS-level sandbox choices for safely handling agent file access.
## History

- [[worklog/20261127-063146-closeout-consolidating-project-instructions.md]] — Crystallized closeout for plan/20261127-062932-consolidating-project-instructions.md
- [[worklog/20261127-160555-closeout-repair-configuration-fixtures-and-require-the-current-contract.md]] — Crystallized closeout for plan/20261127-154050-repair-configuration-fixtures-and-require-the-current-contract.md
- [[worklog/20261127-200421-closeout-plugin-source-ack-nak-propagation.md]] — Crystallized closeout for plan/20261127-171228-plugin-source-ack-nak-propagation.md
- [[worklog/20261129-104214-closeout-mongodb-driver-v2-migration.md]] — Crystallized closeout for plan/20261128-134623-mongodb-driver-v2-migration.md
- [[worklog/20261129-114554-closeout-runner-cancellation-propagation.md]] — Crystallized closeout for plan/20261129-110221-runner-cancellation-propagation.md
- [[worklog/20261129-160334-closeout-implement-nats-request-responder-contract.md]] — Crystallized closeout for plan/20261129-155244-implement-nats-request-responder-contract.md
- [[worklog/20261201-084406-workspace-and-agent-backend-implementation.md]] — Implemented attempt-scoped Git workspaces plus ACP and ADK runners; OpenCode ACP passes a model proof but remains unqualified for filesystem confinement.
- [[worklog/20261201-141050-complete-workspace-and-agent-backend-implementation.md]] — Implemented an attempt-scoped workspace and both ADK and containerized ACP runners with virtual event-scoped MCP file access. Focused tests, lint, and build pass; live Copilot ACP/MCP remains unverified without a usable credential and model call.
- [[worklog/20261201-144118-add-deterministic-acp-container-end-to-end-test.md]] — Added and ran a Docker-backed ACP/MCP integration test that verifies event file policy, patch integrity, cancellation, and container cleanup without model-provider usage. Fixed MCP host-header rejection for Colima gateway traffic while keeping bearer authentication mandatory.
- [[worklog/20261201-161817-complete-configurable-local-acp-execution.md]] — Added configurable local-process ACP execution with event-scoped MCP tools, documented its host-permission boundary, and verified it with deterministic, Docker and live Copilot tests.
- [[worklog/20261202-063327-closeout-implement-source-agnostic-payload-workspaces-for-file-based-runners.md]] — Crystallized closeout for plan/20261201-220049-implement-source-agnostic-payload-workspaces-for-file-based-runners.md
- [[worklog/20261203-072515-workspace-condiviso-tra-runner.md]] — Implementa il workspace condiviso tra runner Git, Docker e HTTP, con modalità payload ACP/ADK e nuove configurazioni di esempio. Registra i test superati e le verifiche di integrazione e gate rimaste sospese.
- [[worklog/20261203-093837-closeout-correzioni-al-workspace-condiviso-dopo-la-verifica-di-luna.md]] — Crystallized closeout for plan/20261203-085448-correzioni-al-workspace-condiviso-dopo-la-verifica-di-luna.md
- [[worklog/20261203-111810-closeout-integrare-i-test-e2e-del-workspace-con-docker-compose.md]] — Crystallized closeout for plan/20261203-095604-integrare-i-test-e2e-del-workspace-con-docker-compose.md
- [[worklog/20261203-155609-closeout-consolidare-i-test-e2e-degli-eventi-ed-estenderli-a-postgresql-e-kafka.md]] — Crystallized closeout for plan/20261203-140350-consolidare-i-test-e2e-degli-eventi-ed-estenderli-a-postgresql-e-kafka.md
- [[worklog/20261203-215024-closeout-esempio-deployment-statico-git-caddy.md]] — Crystallized closeout for plan/20261203-213225-esempio-deployment-statico-git-caddy.md
- [[worklog/20261204-074259-closeout-estendere-il-gate-sdt-ai-controlli-richiesti.md]] — Crystallized closeout for plan/20261204-072631-estendere-il-gate-sdt-ai-controlli-richiesti.md
- [[worklog/20261204-075423-closeout-integrare-il-connettore-filesystem-ufficiale.md]] — Crystallized closeout for plan/20261204-064226-integrare-il-connettore-filesystem-ufficiale.md
