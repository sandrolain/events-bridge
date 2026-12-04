---
kind: analysis
uid: 01a23b1d-3e3d-7585-94c9-215be5e831e0
title: Ambiente Docker Compose per i test E2E del workspace
summary: Inventario dei test esistenti e requisiti per uno stack E2E riproducibile con Git, Docker e ricezione HTTP.
context: Verificare il supporto esistente e pianificare i test completi delle pipeline workspace
objective: workspace-compose-e2e
categories:
  - improvement
status: active
created: 2026-12-03T08:55:01Z
updated: 2026-12-03T08:58:14Z
project: events-bridge
links:
  - analysis/20261203-094456-verifica-indipendente-delle-correzioni-di-luna-al-workspace-condiviso.md
  - plan/20261203-085448-correzioni-al-workspace-condiviso-dopo-la-verifica-di-luna.md

sources:
  - analysis/20261203-094456-verifica-indipendente-delle-correzioni-di-luna-al-workspace-condiviso.md
  - plan/20261203-085448-correzioni-al-workspace-condiviso-dopo-la-verifica-di-luna.md
plans_ids:
  - 01a23b1e-3379-73f7-a97b-88616c69e190
---
## Problema

Serve una suite ripetibile che avvii Events Bridge con i plugin reali, recuperi fixture da un server Git locale, esegua un runner Docker e verifichi i byte pubblicati al ricevitore HTTP. Il risultato atteso è un'implementazione futura. Questa analisi documenta l'inventario e gli obiettivi da cui deriva il piano.

## Stato attuale

| Risorsa | Cosa copre già | Confine |
| --- | --- | --- |
| [Compose di sviluppo](../../localtest/compose.yaml#L59) | Gitea con SQLite, porta HTTP locale, volumi persistenti e altri servizi per lo sviluppo. | Gitea usa un tag mobile. Nel file non ci sono inizializzazione del repository fixture, ricevitore HTTP o verifiche della pipeline. |
| [Compose del bridge](../../docker/docker-compose.yaml) | Avvio di Events Bridge, NATS, Redis e PostgreSQL. | Non esegue il flusso Git → Docker → HTTP e non predispone i servizi necessari a verificarlo. |
| [Esempio Git](../../testers/config/git-docker-http.yaml) e [esempio multipart](../../testers/config/http-multipart-docker-http.yaml) | Configurazioni delle pipeline con runner Git, Docker e HTTP. | Usano endpoint segnaposto. Il [test di configurazione](../../src/config/config_test.go#L38) carica configurazioni e plugin compilati senza elaborare eventi. |
| [Esempio Git → WASM → HTTP](../../testers/config/git-wasm-http.yaml) | Avvio di un ricevitore httptool e del binario con un repo Gitea già disponibile. | Configurazione di prova manuale che presuppone account e repo. Mancano seed, asserzioni sui byte e isolamento per esecuzione. |
| [Test Docker](../../src/connectors/docker/dockerrunner_integration_test.go#L17), [test ACP](../../src/connectors/acp/acprunner_integration_test.go) e [Taskfile](../../taskfile.yaml#L120) | Container e workspace reali per singoli runner. Il task di integrazione esegue Kafka, Redis e PostgreSQL via Testcontainers. | Le prove di workspace sono per componente. La [CI attuale](../../.github/workflows/ci.yml#L76) non avvia la pipeline con Gitea e ricevitore. |

La composizione dei due stack esistenti è stata verificata con `docker compose -f … config --services`. L'inventario è circoscritto al repository locale e alle due configurazioni Compose. Le pipeline combinate della [verifica delle correzioni di Luna](20261203-094456-verifica-indipendente-delle-correzioni-di-luna-al-workspace-condiviso.md) sono state eseguite con un driver temporaneo, un repository locale e un ricevitore HTTP di prova. Da quella verifica è emersa la regressione su un payload Git valido accompagnato da metadati legacy concorrenti.

## Assunzioni

- **Confidenza alta.** Il binario e i plugin possono essere compilati e avviati sull'host di test. Le prove precedenti hanno usato il caricamento ordinario dei plugin su Colima.
- **Confidenza alta.** Il daemon deve accedere al percorso host del workspace per il bind mount. Compose può ospitare separatamente i servizi di supporto.
- **Confidenza media.** Gitea è il server Git da riusare perché già presente nel progetto. La procedura di bootstrap, il tag da fissare e la verifica su CI sono scelte di implementazione da qualificare con fixture reali.

## Criteri e indirizzo di integrazione

Lo stack E2E ha un proprio progetto Compose. Avvia un Gitea isolato con repository di prova predisposti e un ricevitore HTTP che conserva le richieste osservabili per scenario. Il driver avvia il binario Events Bridge sull'host, con plugin ricompilati insieme, e indirizza il bridge agli endpoint locali esposti da Compose. Il runner Docker monta il workspace dal percorso host accessibile al daemon.

```mermaid
flowchart LR
    T["Driver E2E"] -->|Invia evento| B["Events Bridge sull'host<br/>Plugin reali"]
    B -->|Clone HTTP| G["Gitea con repository seed"]
    B -->|Bind mount del workspace| D["Container di elaborazione"]
    B -->|POST del file| R["Ricevitore HTTP"]
    T -->|Legge le richieste catturate| R
    subgraph C["Progetto Docker Compose isolato"]
        G
        R
    end
```

Gli output attesi provengono da fixture con contenuti distinti per versioni e scenari. La suite confronta byte e cardinalità dei POST. Verifica anche gli esiti ACK/NAK osservabili via HTTP, il cleanup locale e la persistenza di un POST già riuscito dopo un errore successivo. Lo scenario Git con mappatura payload e metadati legacy concorrenti ha come esito atteso il successo. Il risultato 500 osservato nella revisione è il caso di regressione da riprodurre finché la correzione di prodotto è assente.

## Objectives

- [ ] O1 Un comando avvia servizi isolati e riutilizzabili con versioni dichiarate, due stati Git distinguibili, dati multipart versionati e un ricevitore HTTP interrogabile. <!-- c1 -->
- [ ] O2 La suite compila e avvia il bridge con i plugin ordinari. Verifica Git → Docker → HTTP per riferimenti da payload e metadati, e multipart → Docker → HTTP, confrontando i byte e il numero delle pubblicazioni. <!-- c2 -->
- [ ] O3 I casi negativi verificano repository escluso, errore e timeout Docker, e permanenza di un POST già riuscito. Il test di precedenza della mappatura segnala esplicitamente la regressione residua. <!-- c3 -->
- [ ] O4 Le esecuzioni si isolano a vicenda. La suite chiude il processo, rimuove workspace, container, volumi e rete propri e conserva diagnostica leggibile in caso di fallimento. <!-- c4 -->
- [ ] O5 La suite ha un ingresso locale documentato e può essere richiamata in CI separatamente dai test di package. L'esecuzione esplicita distingue prerequisiti mancanti, fallimento dell'infrastruttura e regressione di prodotto. <!-- c5 -->

## Confini

Lo stack serve la pipeline workspace nello stesso processo. Sono esclusi la correzione di prodotto della precedenza Git, il test di servizi esterni o modelli AI, la pubblicazione Git, i daemon Docker remoti privi del percorso condiviso e il cambiamento dei gate CI obbligatori.
