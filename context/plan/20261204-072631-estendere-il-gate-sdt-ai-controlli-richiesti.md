---
kind: plan
uid: 01a23fbb-a4d1-7eed-a9ea-d91ffbeac810
summary: Aggiunge lint, gosec e govulncheck al gate SDT e registra una revisione mensile delle dipendenze.
context: "Richiesta utente del 2026-12-04: rendere lint e i controlli gosec/govulncheck parte del gate SDT e ricordare mensilmente l'aggiornamento delle dipendenze."
status: completed
created: 2026-12-04T06:26:31Z
updated: 2026-12-04T06:44:07Z
sources: [briefing/onboarding.md]
project: events-bridge
---
## Objective
Add the requested lint and security checks to the SDT delivery gate, and register recurring monthly dependency maintenance.

## Constraints and assumptions
- Use the existing Taskfile lint command and the installed security scanners over project packages.
- SDT recurring rules use a 30-day cadence. Do not record an update as completed when none has been performed.

## Out of scope
- Updating dependencies now.
- Changing GitHub Actions workflows or adding dependencies.

## Design contract
- Declare gate steps in `.sdt.yaml`; the gate stops at the first failed command.
- Reuse `task lint`; run `gosec ./src/...` and `govulncheck ./src/...`.
- Store the 30-day dependency review through `sdt context memo add rule`, with its action linked to `context/instructions/development.md`.
## Phases

### Phase 1 — Configure requested checks
Goal: Make lint, gosec and govulncheck explicit SDT gate steps.
Depends on: none
Analysis objectives: User request
Approach: Add only the three requested checks to the existing project configuration and create the recurring memo rule.
- [x] Add lint, gosec and govulncheck gate steps. <!-- c1 -->
- [x] Add the 30-day dependency review rule. <!-- c2 -->

### Phase 2 — Validation
Goal: Confirm the gate reads the new configuration and the memo register contains the intended cadence and action.
Depends on: Phase 1
Analysis objectives: User request
Approach: Run the SDT gate and read back the rule; report any existing security findings.
- [x] Validate the gate and memo rule. <!-- c3 -->

## Review

Verify-step protocol: each finding ends as **CONFIRMED**, **DISPROVED**,
**UNVERIFIED** or **DISCREPANT**, with evidence (command output, file path).
An independent pass validates findings; the author of the phase does not self-approve.

### Findings

- [x] The SDT gate parsed the configured steps; lint passed, gosec failed on 19 findings, and govulncheck was not-run after the failure. — CONFIRMED <!-- c4 -->
- [x] The dependency review rule is registered every 30 days and is initially due now. — CONFIRMED <!-- c5 -->

### Gate

2026-12-04T06:39:43Z (sdt agent gate) — FAILED at step gosec
Schema: 1; revision: 4d18b8950aeabcfc13c5c869316af565dc3a7fbd; dirty: true; config SHA-256: cb6fe5a54f05dbcece798b5b6b99eb8192c5c73dbb9f0cc6a838d726408c7412
- lint: passed (17.60s)
  Reason: command exited successfully
- gosec: failed (22.40s)
  Reason: exit status 1
- govulncheck: not-run (0.00s)
  Reason: stopped after failure at gosec
