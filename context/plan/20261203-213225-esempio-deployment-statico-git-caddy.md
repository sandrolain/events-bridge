---
kind: plan
uid: 01a23d9b-ba33-755c-97af-7bbbf4526a0a
summary: "Esempio Compose end-to-end: push di un sito su Gitea, build via Events Bridge, pubblicazione atomica di dist su volume condiviso e serving con Caddy."
context: Aggiungere un esempio riproducibile con Gitea, Events Bridge, build Docker, pubblicazione atomica di dist e Caddy su localhost.
status: completed
created: 2026-12-03T20:32:25Z
updated: 2026-12-03T20:51:23Z
project: events-bridge
agent: codex
---
## Objective
Deliver a runnable local stack that accepts site pushes into a minimal Git server, builds each observed commit through Events Bridge, and atomically publishes only the generated dist directory for Caddy to serve at site.localhost.

## Constraints and assumptions
- Keep implementation under examples/site-deploy, except a small optional build argument in docker/Dockerfile to compile the example runner plugin and install docker-cli into its image.
- Reuse the repository connector plugin ABI, built-in Git and Docker runners, and Go standard library; add no Go dependency.
- Pin Gitea, Caddy, Go builder, and Node build images.
- A single Events Bridge instance processes this demo; the Git source polls its configured main branch.
- DockerRunner binds the workspace through the Docker daemon, so init generates a host absolute path mounted at the same path inside Events Bridge.

## Out of scope
Production credentials, multiple sites, TLS, durable deployment retries, CI integration, and changes to the Git source delivery contract.

## Design contract (style, architecture, dependencies)
Use Gitea for HTTP Git push and repository initialization, existing Git and Docker runners for checkout and build, an example-only Go plugin runner for validated dist copying and atomic release activation, and Caddy for read-only static serving. Store workspaces at the same absolute host/container path for Docker bind mounts. Store releases and current under one named Docker volume so the staging rename and current symlink replacement stay on one filesystem. Keep demo credentials local-only and document the Docker socket privilege.

## Phases
### Phase 1 — Atomic static publisher
**Goal:** Publish only a validated dist tree as an immutable release and atomically activate it.
**Depends on:** none
**Covers:** deploy-runner boundary
- [x] Add an example-only Go runner plugin with configured deploy root and workspace requirements. <!-- c1 -->
- [x] Reject missing dist, unsafe paths, symlinks, non-regular files, and invalid Git commit identifiers. <!-- c2 -->
- [x] Stage files under releases on the destination volume and switch current with a temporary symlink rename. <!-- c3 -->

### Phase 2 — Compose stack and initialization
**Goal:** Provide the local Git-to-Caddy runtime with working Docker bind mounts.
**Depends on:** Phase 1
**Covers:** local workflow
- [x] Add pinned Gitea, Events Bridge, and Caddy services and shared asset volume. <!-- c4 -->
- [x] Add example Dockerfile build arguments for the example plugin and Docker CLI. <!-- c5 -->
- [x] Add an init script that creates a demo account and repository, seeds a static site, and writes the absolute workspace path file. <!-- c6 -->
- [x] Configure Git polling, repository import, Docker build, static publication, and Caddy for site.localhost:8080. <!-- c7 -->

### Phase 3 — Usage documentation
**Goal:** Make the example operable from a clean checkout.
**Depends on:** Phase 2
**Covers:** operator instructions
- [x] Document initialization, startup, push URL, deploy wait, served URL, and teardown. <!-- c8 -->
- [x] Document local-only credentials, Docker socket access, same-path bind requirement, and Git polling/retry limits. <!-- c9 -->

### Phase 4 — Validation
**Goal:** Review example inputs and paths against the implementation contract.
**Depends on:** Phases 1–3
**Covers:** delivery
- [x] Inspect Compose interpolation, connector options, mount paths, and host commands for consistency. <!-- c10 -->
- [x] Record that no Docker integration run or tests were executed in this change. <!-- c11 -->

## Completion criteria
- The example contains all Compose, init, publisher, and sample-site files needed for the documented workflow.
- Caddy serves only a completed release through site.localhost:8080.
- No test or Docker stack is run as part of this change.
## Review

### Findings
- CONFIRMED: the publisher stages the copied dist tree under the destination volume and replaces current with a same-volume symlink rename.
- CONFIRMED: the Compose topology mounts the workspace path identically for the bridge and host Docker daemon, and exposes the asset volume read-only to Caddy.
- UNVERIFIED: Gitea initialization, Docker build execution, and the served localhost response were not exercised in this change.

### Gate
- NOT RUN: no tests or Docker Compose stack were run.
