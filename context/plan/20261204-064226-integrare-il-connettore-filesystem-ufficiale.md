---
kind: plan
uid: 01a23f93-48de-79d2-ba29-48a1a133d000
summary: Pianifica pubblicazione atomica di directory, watcher locale con aggregazione e rate limit e migrazione della demo al connettore ufficiale.
objective: filesystem-connector
status: completed
created: 2026-12-04T05:42:26Z
updated: 2026-12-04T06:54:23Z
project: events-bridge
links:
  - analysis/20261204-062842-runner-e-source-filesystem-per-pipeline-locali.md

sources:
  - analysis/20261204-062842-runner-e-source-filesystem-per-pipeline-locali.md

analysis_id: 01a23f86-b41d-7276-9044-dfb27a8f1fc7
---

## Objective

Integrare source e runner filesystem ufficiali. Il runner attiva release complete di una directory del workspace. La source emette gruppi limitati di cambiamenti di una directory locale. La demo site-deploy esercita il runner ufficiale da Git a Caddy.

## Constraints and assumptions

Destinazioni e radici configurate dall’operatore. Filesystem locale, una directory osservata senza ricorsione, nessun accesso a contenuti dal watcher. Un solo processo scrivente per destinazione. Gli eventi sono notifiche, senza ACK, NAK, replay o garanzie di consegna.

## Out of scope

Inbox, FTP, scrittura di un singolo file, retention automatica e scansioni di recupero.

## Design contract

Go e ABI dei connector esistenti, con source e runner separati in src/connectors/filesystem. Riutilizzare le regole del workspace. Usare fsnotify v1.10.1, già presente nel modulo e confermato dall’utente il 2026-12-04; le API di watcher, eventi e overflow sono verificate nella documentazione installata. La versione più recente non è verificata perché crawldown non ha risolto il DNS. Il rate limit regola la frequenza dei batch in uscita, non blocca la lettura delle notifiche del backend. Durante una raffica, accorpare le operazioni per percorso relativo entro una finestra con durata massima. Limitare la cardinalità dei batch e la memoria sotto pressione. Se il backend perde eventi o si esaurisce lo spazio disponibile, marcare il batch come incompleto e conservare la segnalazione fino alla prossima emissione consentita. Un flusso continuo non deve rimandare l’emissione a tempo indefinito finché il consumatore è disponibile. Esprimere i cambiamenti con soli metadati e distinguere gli eventi accorpati da quelli persi.

## Phase 1 — Pubblicazione atomica

Covers: O1. Dipendenze: nessuna.

- [x] Leggere l’albero con le regole del workspace, rifiutare link e file speciali, imporre limiti su numero e byte effettivi. <!-- c1 -->
- [x] Preparare una release sul volume di destinazione con permessi di lettura definiti e attivarla con rinomina di current. Serializzare le attivazioni per destinazione e conservare la release attiva in caso di fallimento prima dello scambio. <!-- c2 -->
- [x] Verificare che soltanto l’albero selezionato diventi pubblico e che un errore lasci la release precedente servibile. <!-- c3 -->

## Phase 2 — Watcher filesystem

Covers: O2. Dipendenze: nessuna.

- [x] Definire configurazione ed eventi: filtro, finestra di aggregazione, frequenza di emissione, limite di percorsi, indicatore di perdita e arresto cancellabile. <!-- c4 -->
- [x] Implementare l’accorpamento per percorso e una memoria limitata con consumatore lento. Segnalare le perdite senza scansione, rispettando il limite anche per i batch che le segnalano. <!-- c5 -->
- [x] Provare con clock e backend controllati il flusso continuo, i duplicati, i molti percorsi distinti, l’overflow e la chiusura. Verificare su filesystem locale creazione, modifica e sostituzione per rinomina. <!-- c6 -->

## Phase 3 — Esempio e documentazione

Covers: O3. Dipendenze: fase 1.

- [x] Collegare la demo al runner ufficiale e confinare il Dockerfile e le dipendenze specifiche della demo a examples/site-deploy. Rimuovere le aggiunte dedicate dal Dockerfile generale. <!-- c7 -->
- [x] Documentare configurazione del connettore, significato del batch incompleto, limiti di consegna, montaggi e comandi di avvio. <!-- c8 -->

## Phase 4 — Validation

Covers: O1, O2, O3. Dipendenze: fasi 1–3.

- [~] Eseguire i test mirati del connettore e del workspace, task build e task lint. Eseguire reindex e lint SDT con confronto rispetto al baseline. <!-- c9 -->
- [~] Avviare la demo in Compose e verificare inizializzazione Git, prima release su Caddy, aggiornamento dopo push e permanenza dell’ultima release valida dopo una build fallita. (waived: Live Compose verification needs a Linux host and running Docker daemon; this host is Darwin and Colima is unavailable.) <!-- c10 -->
- [~] Far leggere le istruzioni della demo a un contesto fresco. Registrare la verifica come differita se non disponibile. (waived: Cold-reader verification needs an independent fresh context, unavailable in this session.) <!-- c11 -->

## Completion criteria

Le prove della fase Validation coprono separatamente attivazione, consegna degli eventi e demo. Registrare gli esiti e le prove ancora richieste per la consegna.

## Review

Verify-step protocol: each finding ends as **CONFIRMED**, **DISPROVED**,
**UNVERIFIED** or **DISCREPANT**, with evidence (command output, file path).
An independent pass validates findings; the author of the phase does not self-approve.

### Findings

- [ ] O1: il runner pubblica solo sourcePath, rifiuta symlink/file speciali e supera i limiti usando byte effettivamente copiati; test TestFilesystemRunnerPublishesSelectedWorkspaceDirectory e TestFilesystemRunnerLeavesCurrentReleaseOnFailedCopy passati con go test -race ./src/connectors/filesystem. — CONFIRMED <!-- c12 -->
- [ ] O2: la source filtra e aggrega per percorso, emette al massimo a emitInterval, conserva i batch incompleti e segnala overflow del backend, coda interna e maxPaths; test con clock/backend controllati, consumer lento e filesystem locale passati con go test -race ./src/connectors/filesystem. — CONFIRMED <!-- c13 -->
- [ ] O3: la configurazione site-deploy carica filesystem.so per NewRunner e NewSource; Compose valida la configurazione e il Dockerfile specifico include solo Git, Docker, filesystem e docker-cli. Evidenze: TestSiteDeployExampleResolvesOfficialFilesystemRunner e docker compose config --quiet passati. — CONFIRMED <!-- c14 -->
- [ ] c9: package tests, workspace tests, build, lint, formatting, and example Dockerfile checks passed; SDT reindex/lint ran with three warnings on unrelated plans, but context/lint-baseline.json is absent, so the baseline delta is unverified. — UNVERIFIED <!-- c15 -->
- [ ] c10: Compose configuration validates, but the live stack was not run; host is Darwin, docker info cannot connect to the Colima daemon, and the demo init script requires Linux stat -c. — UNVERIFIED <!-- c16 -->
- [ ] c11: cold-reader check deferred because no independent fresh context is available in this session. — UNVERIFIED <!-- c17 -->
- [ ] Repository gate: lint passed with 0 issues; gosec failed on 19 reports in unrelated existing files and reported none in src/connectors/filesystem; govulncheck was not run by the fail-closed gate, and a direct run could not fetch vuln.go.dev because DNS is unavailable. — CONFIRMED <!-- c18 -->

### Gate

2026-12-04T06:46:27Z (sdt agent gate) — FAILED at step lint
Schema: 1; revision: 4d18b8950aeabcfc13c5c869316af565dc3a7fbd; dirty: true; config SHA-256: cb6fe5a54f05dbcece798b5b6b99eb8192c5c73dbb9f0cc6a838d726408c7412
- lint: failed (0.93s)
  Reason: exit status 1
- gosec: not-run (0.00s)
  Reason: stopped after failure at lint
- govulncheck: not-run (0.00s)
  Reason: stopped after failure at lint

2026-12-04T06:49:20Z (sdt agent gate) — FAILED at step gosec
Schema: 1; revision: 4d18b8950aeabcfc13c5c869316af565dc3a7fbd; dirty: true; config SHA-256: cb6fe5a54f05dbcece798b5b6b99eb8192c5c73dbb9f0cc6a838d726408c7412
- lint: passed (6.17s)
  Reason: command exited successfully
- gosec: failed (8.70s)
  Reason: exit status 1
- govulncheck: not-run (0.00s)
  Reason: stopped after failure at gosec

> Closed with `--allow-unfinished` (2026-12-04): Implementazione e verifiche locali concluse; il delivery gate gosec, il collaudo Compose e la lettura indipendente restano non verificati per limiti del repository e dell’ambiente.

2026-12-04T07:36:57Z (sdt agent gate) — passed
Schema: 1; revision: 33e8fc7ab0bb67ed125387a5341ed713cf334ade; dirty: true; config SHA-256: a6a685a458ae4c12496f1f0f8767153e8fdab3d5ab2f1decd713adfec34b808e
- lint: passed (27.93s)
  Reason: command exited successfully
- gosec: passed (12.38s)
  Reason: command exited successfully
- govulncheck: passed (11.63s)
  Reason: command exited successfully
