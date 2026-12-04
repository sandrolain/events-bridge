---
kind: analysis
uid: 01a23f81-8c49-7608-8c0c-7fc0e86f484a
title: Pubblicazione atomica di directory come connettore ufficiale
summary: Valuta un runner filesystem per pubblicare directory del workspace come release atomiche e definisce confini, packaging e prove per integrarlo.
categories:
  - research
status: active
created: 2026-12-04T05:23:04Z
updated: 2026-12-04T05:23:25Z
project: events-bridge
links: ["plan/20261203-213225-esempio-deployment-statico-git-caddy.md","analysis/20261202-204240-contratto-di-propagazione-del-filesystem-tra-runner.md"]

sources: ["plan/20261203-213225-esempio-deployment-statico-git-caddy.md","analysis/20261202-204240-contratto-di-propagazione-del-filesystem-tra-runner.md"]
---

## Oggetto

Analisi informativa. Valutare se promuovere il publisher di examples/site-deploy a connettore ufficiale e quale contratto e prove richiedere prima di farlo.

## Riscontri

- Il prototipo legge direttamente il percorso host del workspace, copia dist nello staging e cambia current con una rinomina. La sequenza è utile per pubblicare un albero completo, ma la lettura diretta salta le regole readPaths e i limiti del workspace. Il controllo dei link sull'ultimo componente di sourcePath non copre gli antenati. Il limite totale è calcolato dalle dimensioni dichiarate prima della copia. Lo staging creato con MkdirTemp conserva normalmente permessi 0700 dopo la rinomina. Una release esistente viene riattivata dopo avere controllato soltanto che sia una directory.
- Il prototipo richiede git.import.commit e index.html. Sono convenzioni della demo. La pipeline supporta workspace preparati anche da altre sorgenti e runner.
- task build e il Dockerfile enumerano già le directory dei connettori sotto src/connectors. Gli argomenti EXTRA_CONNECTOR_PACKAGE ed EXTRA_RUNTIME_PACKAGES e la COPY dell'esempio introducono un legame evitabile. Il Docker runner richiede comunque un client Docker e accesso al daemon. La compilazione host del solo plugin non prova il caricamento: il Dockerfile attuale compila il bridge senza CGO e i plugin con CGO, con builder Debian e runtime Alpine. Verificare il caricamento reale nel runtime scelto e trattare eventuali difetti dell'immagine generale separatamente.

## Assunzioni e limiti

- Alta confidenza: la demo usa una VM Linux con filesystem locale condiviso fra publisher e Caddy. La rinomina di current costituisce il confine di pubblicazione. Non dimostra persistenza dopo perdita di alimentazione né coerenza fra richieste HTTP distinte.
- Media confidenza: il caso è riutilizzabile per documentazione, report e artefatti prodotti da pipeline. È un'inferenza tecnica, non una misura dell'adozione.

## Opzioni considerate

### Runner ufficiale per release su filesystem locale

Pubblica una directory da workspace attraverso una destinazione configurata. La stessa implementazione copre altri produttori e consumatori di file.
- **Outcome:** proposed (raccomandato se si adotta il contratto seguente).

### Publisher confinato alla demo

Usare un Dockerfile dell'esempio per compilare il solo plugin dimostrativo. Costa meno come prodotto ma lascia all'esempio la manutenzione della copia, dei limiti e dei casi di errore.
- **Outcome:** proposed (alternativa se la funzionalità rimane specifica della demo).

## Contratto proposto

- Runner filesystem con una modalità di pubblicazione per release. Input: sourceDir relativo al workspace e destinazione assoluta fissa in configurazione. Il publisher assegna un ID univoco a ogni release; l'eventuale commit è metadato di tracciabilità. La presenza di index.html è una verifica della demo.
- Usare le regole di lettura del workspace. Verificare se ListFiles e ReadFile bastano al contratto: oggi la lista omette voci e ha un tetto fisso, mentre ReadFile carica il file in memoria. Se serve, estendere il workspace con lettura confinata e a flusso che validi l'intero albero e rifiuti link e file speciali. Limitare byte effettivi e numero di file. Un albero non pubblicabile deve fallire per intero.
- Creare lo staging nel volume di destinazione con permessi di staging riservati, assegnare alle directory e ai file finali permessi di lettura dichiarati, chiudere ogni file, rinominare la release completa e sostituire current tramite un link relativo e una rinomina. Un errore prima della sostituzione lascia attiva la release precedente. Rendere esplicito che la scrittura è un effetto esterno e che un errore successivo della pipeline non lo annulla.
- Richiedere un solo processo scrivente per destinazione nella prima versione e serializzare le pubblicazioni nello stesso runner. L'ordine di attivazione è l'ordine di pubblicazione, non l'ordine dei commit Git. La demo tiene build e pubblicazione in serie. Politiche di retry, rollback automatizzato e pulizia delle release restano scelte successive.
- Collocare il connettore in src/connectors/filesystem e separare l'adattamento a Runner dalla copia e dall'attivazione. Riutilizzare la build standard. Togliere dal Dockerfile generale COPIA e ARG dedicati alla demo; fornire Docker CLI e immagine compatibile con i plugin nel Dockerfile dell'esempio. Caddy monta in sola lettura il solo volume delle release.

## Verifiche richieste prima dell'integrazione

| Livello | Prova |
| --- | --- |
| Unitari del runner | Pubblica solo la directory configurata, conserva byte e sottocartelle, funziona senza metadati Git e senza index.html. |
| Confini | Rifiuta percorsi e componenti symlink, file speciali, file negati dalla policy, input mancante e superamento dei limiti; include file vuoti e output binario. |
| Attivazione | Seconda release completa, lettore con identità diversa, current invariato dopo errore di copia o attivazione e cancellazione prima dello scambio, cleanup dello staging. Due pubblicazioni nello stesso runner non espongono risultati parziali. |
| Build e plugin | task build, test mirati, task lint. Avvio della pipeline nell'immagine della demo per verificare la compatibilità Go e il mount del workspace. |
| Compose | Init di Gitea, prima risposta Caddy, push con un marcatore nuovo, conferma via HTTP della nuova pagina e rimozione di un asset obsoleto; una build fallita lascia visibile la release precedente. Tentativi di lettura di file del checkout non esposti. |

## Riscontri e fonti

- examples/site-deploy/publish/publish.go, compose.yaml e config.yaml: contratto e confini attuali del prototipo.
- src/workspace/workspace.go, src/connectors/http/httprunner.go e src/connectors/docker/dockerrunner.go: API e precedenti per workspace e pubblicazione.
- docker/Dockerfile e taskfile.yaml: compilazione e distribuzione dei plugin.
- Lettura statica del codice. Le verifiche sopra sono criteri proposti per l'implementazione.

## Signal review

none
