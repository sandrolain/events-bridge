---
kind: analysis
uid: 01a23acb-1b0a-7039-97c1-02eb38b837e4
title: Verifica indipendente del workspace condiviso implementato da Luna
summary: Revisione del commit 69a07e8, riscontri sulle pipeline Docker e discrepanze rispetto alla propagazione di file e payload.
categories:
  - research
status: active
created: 2026-12-03T07:25:18Z
updated: 2026-12-03T07:29:59Z
project: events-bridge
links:
  - plan/20261202-215129-workspace-condiviso-tra-runner-con-git-docker-e-http.md

sources:
  - plan/20261202-215129-workspace-condiviso-tra-runner-con-git-docker-e-http.md
plans_ids:
  - 01a23ae6-1a7d-7b91-95e3-de6f18f317d5
---
## Oggetto

Verifica informativa del commit `69a07e83cd4281feb81d1a97a14fc44563ff98c4` rispetto al piano del workspace condiviso. Il piano riporta una chiusura con verifiche differite. La revisione usa il diff dal commit padre e test indipendenti sul binario e sui plugin ricompilati.

## Riscontri

| Priorità | Evidenza | Effetto |
| --- | --- | --- |
| P1, riprodotto | La preparazione generica del workspace interpreta `git.repository` come ID legacy prima di avviare il runner configurato. La prova HTTP con `repositoryPath: git.repository`, `refPath: git.commit` e un URI Git ammesso ha risposto 500. Il log riporta `workspace repositories are not configured for metadata "git.repository"`. | Una mappatura ammessa e configurata fallisce prima che il runner Git possa leggerla. Separare il workspace neutro dalla risoluzione della base legacy. |
| P1, riscontro statico | Il runner confronta `canonical` con `allowedRepositories` ma costruisce l'URL per il clone da `ref.repository`. La canonicalizzazione può modificare il percorso, mentre il transport riceve la rappresentazione originale. | L'allowlist deve autorizzare il repository effettivamente aperto. Passare alla fase di trasporto il valore validato e coprire la coerenza tra validazione e trasporto. |
| P2, riprodotto | Dopo un primo diff di 194 byte, l'invalidazione della cache senza variazioni al workspace restituisce un diff vuoto. Ripristinando un file al contenuto base e aggiungendone un altro, il diff successivo include ancora la modifica del file ripristinato. | Il repository scratch conserva lo stato di un diff precedente. Le patch di agenti successivi possono essere incomplete o contenere modifiche obsolete. Ricostruire il confronto dalla base e dallo stato corrente a ogni rigenerazione. |
| P2, riprodotto | Con MaxRead 2 e MaxWrite 16, una scrittura payload di 4 byte è accettata. La lettura eseguita dai finalizzatori ACP/ADK restituisce `event payload read exceeds 2 bytes`. | Una scrittura esplicita accettata può interrompere l'evento. Separare il trasferimento interno dal limite di lettura degli strumenti. |
| P2, riprodotto | Sovrascrivendo `run.sh` già presente con un file importato con modo `0700`, il risultato resta `0600`. | La copia sostituisce i byte ma conserva il modo precedente. Uno script del repository può risultare non eseguibile nel runner Docker successivo. |

## Prove di esecuzione

- Build isolato del binario e dei plugin HTTP, Git e Docker mediante `go build` e `go build -buildmode=plugin`. Le prove hanno caricato i plugin attraverso l'ingresso ordinario.
- Su Colima con `alpine:latest` già presente, quattro prove sul binario sono passate. Multipart → Docker → HTTP e riferimento Git nel payload → Git → Docker → HTTP hanno pubblicato i byte attesi e pulito il workspace. POST → Docker con exit 7 ha restituito 500, ha conservato il POST riuscito e ha pulito il workspace. Un errore gestito dal comando Docker con exit zero ha lasciato proseguire la pipeline. La quinta prova, con mappatura Git nei metadati sopra descritta, ha riprodotto il blocco.
- Passati `TestDockerRunnerContainerWorkspaceEndToEnd` e gli E2E ACP in processo locale e in Docker, eseguiti con tag `integration`, `EVENTS_BRIDGE_DOCKER_E2E=1` e `EVENTS_BRIDGE_DOCKER_TEST_IMAGE=alpine:latest`. Sono state usate fixture, senza chiamate a modelli AI reali.
- `git diff --check HEAD^ HEAD` e `gofmt -l` sui file Go tracciati non hanno riportato problemi.

## Riferimenti

- [Piano e verifiche precedenti](../plan/20261202-215129-workspace-condiviso-tra-runner-con-git-docker-e-http.md).
- [Preparazione workspace](../../src/bridge/bridge.go#L351), [risoluzione legacy](../../src/bridge/bridge.go#L414) e [runner Git](../../src/connectors/git/gitrunner.go#L160).
- [Generazione della patch](../../src/workspace/patch.go#L82), [importazione dei file](../../src/workspace/workspace.go#L553), [finalizzazione ACP](../../src/connectors/acp/acprunner.go#L302) e [finalizzazione ADK](../../src/connectors/adk/adkrunner.go#L170).

## Verifica conclusiva

- Un timeout Docker reale su Colima ha restituito HTTP 500, ha impedito il POST successivo e ha lasciato vuoto il percorso dei workspace. Il confronto dei container prima e dopo non ha rilevato residui del test.
- Passati task fmt-check e task lint, con zero segnalazioni, dopo che Go ha rimosso i file temporanei generati dalla suite.
- La suite completa go test -count=1 -p 1 -timeout 120s ./src/... ha superato i package modificati e gRPC. Il package plugin/manager ha fallito in TestPluginStartManagedProcess con DeadlineExceeded. Il rerun isolato ha riprodotto il timeout. Il codice del plugin manager è invariato nel commit esaminato e il worklog di Luna registra lo stesso timeout.
- Il gate integrale task check resta da eseguire. Le conclusioni sul commit si basano sui flussi indicati e sui cinque riscontri. Le prove e i riscontri non hanno modificato i sorgenti. Signal review: none.
