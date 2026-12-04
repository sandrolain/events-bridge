---
kind: plan
uid: 01a23b1e-3379-73f7-a97b-88616c69e190
summary: Piano per fixture Git e HTTP isolate, avvio del bridge con plugin reali e verifica di pipeline, regressioni e cleanup.
context: Introdurre una suite E2E riproducibile per Git, Docker e HTTP
status: completed
created: 2026-12-03T08:56:04Z
updated: 2026-12-03T10:18:10Z
project: events-bridge
links: ["analysis/20261203-095501-ambiente-docker-compose-per-i-test-e2e-del-workspace.md"]

sources: ["analysis/20261203-095501-ambiente-docker-compose-per-i-test-e2e-del-workspace.md"]
analysis_id: 01a23b1d-3e3d-7585-94c9-215be5e831e0
objective: workspace-compose-e2e
depends_on: []
agent: Codex
---
## Objective

Integrare una suite E2E che verifichi il prodotto compilato in un ambiente Docker Compose predisposto, con server Git e ricevitore HTTP. Il comando di test deve costruire le fixture, elaborare eventi tramite i plugin reali e confrontare il risultato osservato alla destinazione con quanto atteso. Gli obiettivi provengono dall'[analisi](../analysis/20261203-095501-ambiente-docker-compose-per-i-test-e2e-del-workspace.md).

## Constraints and assumptions

- Riutilizzare Gitea, già presente nel Compose di sviluppo. Usare un progetto Compose E2E dedicato e immagini con versione esplicita, qualificando i tag selezionati su Linux e Colima.
- Eseguire Events Bridge e il driver sull'host di test. Git e il ricevitore sono servizi Compose. Il runner Docker usa lo stesso daemon della suite e monta la directory del tentativo visibile dal daemon.
- Il driver usa binario e plugin compilati insieme. Le richieste arrivano alla vera source HTTP e i runner vengono caricati con il percorso di produzione.
- Repository, account di seed e token appartengono alla fixture. La pipeline legge un Git di test via HTTP, senza servizi Internet in esecuzione. Il download iniziale di tool o immagini è prerequisito separato.
- La regressione già riprodotta con `referenceFrom: payload` e metadati Git legacy concorrenti ha come esito atteso il successo. Finché il codice restituisce 500 il test deve segnalarlo come fallimento.

## Out of scope

Correzioni ai runner di produzione, pubblicazione Git, commit sulle fixture esterne, test di modelli AI, mantenimento di volumi tra esecuzioni e promozione a gate CI obbligatorio. Il supporto a daemon remoti privi di accesso al percorso host resta fuori dal piano.

## Design contract

- **Percorsi proposti.** `localtest/workspace-e2e/` contiene Compose, bootstrap e immagini di fixture. `testers/e2e/workspace/` contiene driver e scenari. Build, configurazioni generate, log e workspace per l'esecuzione locale vanno in una directory univoca sotto `context/tmp/`.
- **Risoluzione risorse.** Usare un nome progetto Compose univoco. Le porte dei servizi di supporto sono pubblicate solo su loopback. Il driver usa gli indirizzi effettivi della propria esecuzione, impostando l'URL pubblico Gitea in modo coerente e verificando il clone diretto prima dei test.
- **Osservazione.** Un ricevitore HTTP di test, con libreria standard Go, registra il body binario e i dati necessari a correlare le richieste. Espone readiness e una lettura delle catture per scenario. Impone limiti al body e conserva ordine e cardinalità. I test confrontano byte reali o digest calcolati dalla fixture, oltre al numero di pubblicazioni.
- **Fixture.** Versionare file piccoli, comandi di elaborazione e output attesi. Il seed crea automaticamente un repo con commit e branch dai contenuti distinti e un secondo repo fuori dalle regole di ammissione. Il driver conosce gli hash ricavati dal seed e confronta gli output con dati attesi indipendenti dall'implementazione.
- **Harness.** Usare `testing`, `net/http`, `mime/multipart` ed `os/exec`. Riutilizzare schemi e opzioni degli esempi in `testers/config` e il layout di caricamento `connectors/*.so`. Tenere connettori e driver separati facendo passare richieste reali al binario, coerentemente con i package plugin `main`.
- **Esito ed evidenza.** L'esecuzione esplicita fallisce con una diagnosi precisa in caso di prerequisito mancante, errore di avvio, timeout o divergenza dagli output attesi. Il driver salva status, byte attesi e ricevuti, log del bridge e log Compose pertinenti. La documentazione distingue il setup della suite dal risultato del prodotto.

## Phase 1 — Progetto Compose e fixture deterministiche

**Goal:** predisporre un server Git popolato e un ricevitore HTTP verificabile per ogni esecuzione.

**Covers:** O1, O4

**Depends on:** none

**Approach:** partire dalla configurazione Gitea con SQLite già in `localtest/compose.yaml` e selezionare un'immagine versionata. Avviare solo i servizi della suite. Confermare le interfacce di bootstrap e readiness sulla versione scelta prima di fissarle nel codice. Usare l'interfaccia HTTP di setup o il CLI amministrativo della versione scelta per creare gli account e il repo, poi Git per caricare le fixture.

- [x] Creare il file Compose dedicato con Gitea e il ricevitore. Qualificare immagini e tool richiesti e mantenere i dati nei volumi del progetto con porte su loopback. <!-- c1 -->
- [x] Preparare fixture versionate per due stati Git, uno script eseguibile, un file da rinominare e un file da eliminare. Aggiungere i dati per multipart, il repository escluso e i byte attesi a destinazione. <!-- c2 -->
- [x] Eseguire il seed in modo automatico e ripetibile. L'identità dei commit deve essere leggibile dal driver, e una seconda inizializzazione deve rilevare o ricreare lo stesso stato senza produrre duplicati. <!-- c3 -->
- [x] Implementare il ricevitore con registrazione dei byte, ordine e correlazione per scenario. Coprire con test locali cattura di dati binari, richieste multiple e limite del body. <!-- c4 -->
- [x] Verificare `docker compose config`, readiness e clone HTTP reale dal punto di vista dell'host. La risposta di Git deve essere utilizzabile dal runner con il suo contratto sui redirect. <!-- c5 -->

## Phase 2 — Driver e ciclo di vita del bridge

**Goal:** avviare e fermare il prodotto compilato in una singola esecuzione ripetibile.

**Covers:** O2, O4

**Depends on:** Phase 1

**Approach:** creare un driver Go opt-in che usa il normale caricamento dei plugin. Per ciascuno scenario avviare un bridge isolato con la sua configurazione e un workspace sotto la directory di prova. Riutilizzare lo stack fixture per l'esecuzione e identificare le richieste del ricevitore per scenario, senza dipendenze dall'ordine dei test.

- [x] Compilare il binario e i plugin Git, HTTP e Docker con la toolchain di progetto nella stessa directory di prova. Verificare che il bridge risolva i plugin da quella directory e mostri diagnosi leggibili se un plugin manca. <!-- c6 -->
- [x] Scoprire gli endpoint pubblicati e generare configurazioni valide per la source HTTP e i runner. Usare porte e nomi di prova univoci e verificare che una fixture di mount sia raggiungibile dal daemon scelto. <!-- c7 -->
- [x] Attendere la readiness con deadline usando probe del servizio e del bridge. Inviare HTTP JSON o multipart mediante il driver e correlare richiesta, risposta del bridge e richieste ricevute. <!-- c8 -->
- [x] Registrare teardown sin dall'avvio. Fermare il bridge, verificare la rimozione dei container tramite gli identificativi della prova o il mount dedicato, rimuovere stack e volumi con il nome progetto della suite. Conservare log e diagnostica nello spazio di test. <!-- c9 -->
- [x] Verificare due avvii consecutivi e l'isolamento tra loro. Provare il cleanup anche dopo un errore di avvio o un'interruzione del driver. Limitare la rimozione alle risorse della singola esecuzione. <!-- c10 -->

## Phase 3 — Scenari E2E e regressioni

**Goal:** coprire lo scambio reale di dati, filesystem e pubblicazioni fra i runner.

**Covers:** O2, O3, O4

**Depends on:** Phase 2

**Approach:** costruire scenari indipendenti con richieste reali e asserzioni alla destinazione. Ogni ingresso distingue quale stato Git o multipart deve arrivare al container. Per gli errori, verificare dati inviati e risorse rilasciate oltre allo status della source.

| Caso | Ingresso e verifica |
| --- | --- |
| Git da payload | URI con commit della fixture. Il risultato pubblicato contiene i byte di quel commit provenienti dal mount. |
| Git da metadati | Repository e branch nei campi configurati. Il risultato deve corrispondere al contenuto distinto della branch. |
| Precedenza Git | Mappatura sul payload, URI valida e valore legacy concorrente nei metadati. Attesi successo e un solo POST dei byte del repo scelto dal payload. |
| Politica del repository | Un repo disponibile sul server resta fuori dall'allowlist del runner. Attesi errore, zero POST e cleanup. |
| Upload multipart → Docker → HTTP | Il container legge il file, verifica la presenza del mount, rinomina e rimuove i percorsi previsti. Il ricevitore ottiene un solo POST con i byte finali. |
| Eseguibile Git | Git sovrascrive nel workspace uno script multipart privo di bit eseguibile. Il container lo invoca direttamente e il ricevitore cattura il risultato. |
| Docker e pubblicazioni | Un errore gestito dal comando con exit zero produce il POST atteso. Un exit non zero o timeout impedisce il POST successivo. Un POST intermedio riuscito prima di un errore rimane osservabile. |

- [x] Implementare i due percorsi positivi Git e il test di precedenza con il risultato atteso concordato. Aggiungere il caso repository escluso e verificare lo status e l'assenza di POST. <!-- c11 -->
- [x] Implementare multipart e sovrascrittura eseguibile. Verificare nel container il tree risultante e al ricevitore i byte effettivi. <!-- c12 -->
- [x] Implementare successo dopo errore gestito, exit non zero, timeout e POST intermedio prima di un errore. Verificare status, cardinalità, cleanup e assenza di pubblicazioni tardive. <!-- c13 -->
- [x] Mantenere i casi indipendenti. Accertare che il driver segnali tutti gli esiti e restituisca un errore complessivo quando un caso fallisce, compreso quello di precedenza. <!-- c14 -->
- [x] Confrontare i risultati iniziali con la revisione indipendente di Luna. Registrare separatamente il difetto di prodotto già noto e qualsiasi problema introdotto dalla fixture o dal driver. <!-- c15 -->

## Phase 4 — Task, documentazione e invocazione CI

**Goal:** rendere la suite ripetibile con un comando locale e invocabile dalla CI.

**Covers:** O4, O5

**Depends on:** Phase 3

**Approach:** aggiungere a `taskfile.yaml` un task dedicato, proposto come `task test-e2e-workspace`. Mantenere il comando separato dalla suite di package e da `task test-integration`. Documentare la stessa invocazione per Linux CI, senza cambiare i gate obbligatori esistenti.

- [x] Collegare al task bootstrap, build, driver e teardown. Verificare le modalità con immagini presenti e con un prerequisito mancante. L'avvio richiesto esplicitamente restituisce un errore diagnostico se manca Compose o il daemon. <!-- c16 -->
- [x] Documentare prerequisiti, percorso dei log, profilo delle fixture, comando di pulizia scoped e modalità di lettura degli esiti. Esplicitare il requisito di un bind mount accessibile su Colima e Linux. <!-- c17 -->
- [x] Documentare il richiamo del task da un job Linux separato e la raccolta dei log. Tenere fuori da questo piano la promozione a controllo obbligatorio. <!-- c18 -->
- [ ] Far leggere le istruzioni da un contesto fresco e annotare i punti che il lettore non riesce a riprodurre. Se il controllo non è disponibile, registrarlo come differito. <!-- c19 -->

## Phase 5 — Validation

**Goal:** verificare la riproducibilità dello stack e l'affidabilità dei risultati.

**Covers:** O1, O2, O3, O4, O5

**Depends on:** Phase 4

| Superficie | Riscontro richiesto |
| --- | --- |
| Infrastruttura | Progetto nuovo, repository seed e clone HTTP, receiver raggiungibile, plugin effettivamente caricati. |
| Casi positivi | Byte e numero di POST attesi per entrambe le mappature Git, upload multipart e sovrascrittura eseguibile. |
| Regole ed errori | Repository escluso, precedenza della mappatura, errore gestito e non gestito, timeout e pubblicazione intermedia conservata. |
| Ripetibilità | Due avvii consecutivi, interruzione controllata, assenza di volume, rete, workspace o container della suite dopo teardown. |
| Portabilità | Un'esecuzione su Colima e una su Linux da ambiente pulito. Registrare separatamente le piattaforme a cui si ha accesso. |

- [x] Eseguire il task sulle piattaforme disponibili e annotare versioni, fixture, pass/fail per scenario e risultati di cleanup. Lasciare visibile il fallimento di precedenza finché si riproduce. <!-- c20 -->
- [x] Eseguire i test di package coinvolti, il build e i controlli di formato e lint. Usare `docker compose config` sulla configurazione finale e verificare l'avvio da zero. <!-- c21 -->
- [x] Confermare che il comando restituisca un errore sia per una regressione attesa dal test sia per un guasto di infrastruttura, con diagnostiche distinguibili nei log. <!-- c22 -->
- [x] Eseguire `sdt context reindex` e `sdt context lint`. Registrare in Review verifiche eseguite, piattaforme differite e restrizioni di ambiente. <!-- c23 -->

## Dependency graph

```text
Fixture Compose → Driver del bridge → Scenari E2E → Task e guida → Validation
```

## Verification

- Durante lo sviluppo usare test del ricevitore e del driver, suite Go dei package toccati e `docker compose config`. Usare il task dedicato per la matrice end-to-end.
- Verificare dall'output del driver l'hash Git usato nella prova, l'exit status osservato, il numero di richieste e il confronto tra byte attesi e ricevuti. Per i casi negativi controllare l'assenza di POST e il motivo dell'errore.
- Distinguere il completamento della suite dal risultato del prodotto. Un test ripetibile che riproduce la regressione di precedenza consegna una verifica valida e mantiene la matrice rossa. Una dichiarazione di prodotto conforme richiede il successo di quel caso dopo la relativa correzione.
- Registrare il gate del progetto quando cambia la configurazione di build o test. Alla consegna applicare la verifica di fase, il gate SDT se configurato e il confronto con la baseline di lint.

## Completion criteria

- [x] La suite avvia Gitea e il ricevitore da una fixture riproducibile, compila il bridge e interagisce con i plugin attraverso l'ingresso ordinario. <!-- c24 -->
- [x] Ogni caso della matrice ha asserzioni verificabili. Il caso di precedenza ha un esito atteso di successo e un verdetto effettivo registrato. <!-- c25 -->
- [x] La pulizia è provata su successo, errore e interruzione. I log necessari a distinguere guasti del driver e del prodotto sono consultabili. <!-- c26 -->
- [x] Il task, gli esempi e la documentazione permettono di ripetere la prova. Review indica comandi, piattaforme e limiti. <!-- c27 -->

## Review

### Findings

- **CONFIRMED — payload mapping takes precedence over legacy metadata.** The independent review of Luna's corrections still reproduced a 500 when a valid Git URI in the payload conflicted with legacy `git.repository` metadata. In the final Compose run, `git-payload-precedes-legacy-metadata` returned 202 and the receiver captured the feature commit bytes; see `context/tmp/workspace-e2e-2044154237/results.json` and `logs/git-payload-precedes-legacy-metadata.log`. The earlier discrepancy is resolved by the committed workspace correction.
- **CONFIRMED — the negative scenarios report product causes.** The allowlist case logs `is not allowed`, the nonzero Docker case logs `exit status 7`, the timeout logs `context deadline exceeded`, and the intermediate publication remains captured before `exit status 9`. The driver asserts these error strings, the expected source statuses, capture counts and bytes.
- **CONFIRMED — the fixture and driver defects found during integration were corrected.** Initial runs found generic scenario labels and expected-byte fixtures with trailing newlines absent from runner output. The final run passes all ten independently named scenarios and persists zero scenario assertion errors.
- **UNVERIFIED — independent cold-read of the guide and Linux CI execution.** This environment provides the macOS/Colima daemon only; there is no separate fresh-reader or Linux runner available. README instructions prescribe the Linux task invocation and artifact collection.

### Gate

No `gate:` is declared in `.sdt.yaml`; the recorded gate run reports `no gate declared` and no project commands ran.

2026-12-03T10:16:54Z (sdt agent gate) — excluded
Schema: 1; revision: 692ff0e03a9d7cc8c3ee3e672468cacb2cb1d4d3; dirty: true; config SHA-256: d5eef86de366041891b03cabdd0e400478ef99549e5d7f0929a696eda6774adc

> Closed with `--allow-unfinished` (2026-12-03): c19 is deferred: no independent fresh reader or Linux runner is available in this macOS/Colima session; the limitation is recorded in Review.
