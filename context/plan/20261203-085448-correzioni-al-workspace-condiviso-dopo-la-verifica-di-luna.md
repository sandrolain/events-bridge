---
kind: plan
uid: 01a23ae6-1a7d-7b91-95e3-de6f18f317d5
summary: Piano correttivo per i cinque rilievi sul commit 69a07e8, con regressioni su mappatura e validazione Git, patch, payload e permessi.
context: Risolvere i difetti emersi durante la verifica indipendente del workspace condiviso
objective: workspace-handoff-regressions
status: completed
created: 2026-12-03T07:54:48Z
updated: 2026-12-03T08:39:00Z
project: events-bridge
links:
  - analysis/20261203-082518-verifica-indipendente-del-workspace-condiviso-implementato-da-luna.md
  - plan/20261202-215129-workspace-condiviso-tra-runner-con-git-docker-e-http.md

sources:
  - analysis/20261203-082518-verifica-indipendente-del-workspace-condiviso-implementato-da-luna.md
  - plan/20261202-215129-workspace-condiviso-tra-runner-con-git-docker-e-http.md
depends_on: ["plan/20261202-215129-workspace-condiviso-tra-runner-con-git-docker-e-http.md"]

analysis_id: 01a23acb-1b0a-7039-97c1-02eb38b837e4
---
## Objective

Correggere i cinque rilievi della [verifica indipendente](../analysis/20261203-082518-verifica-indipendente-del-workspace-condiviso-implementato-da-luna.md) sul commit `69a07e8`. Il risultato rende utilizzabili le mappature Git dichiarate, collega la validazione all'URL del clone, rende le patch ripetibili e preserva payload e permessi dei file tra runner.

## Constraints and assumptions

- La base è il [piano di implementazione del workspace condiviso](20261202-215129-workspace-condiviso-tra-runner-con-git-docker-e-http.md). Il bridge conserva proprietà del workspace, cancellazione e settlement. Le modifiche di un passaggio riuscito restano visibili nel tentativo.
- Conservare la firma `Process(context.Context, *message.RunnerInput)`, i campi YAML pubblicati e le modalità ACP/ADK `legacy` e `explicit`. La separazione tra workspace neutro e snapshot legacy può usare una capacità interna opzionale, senza cambiare l'interfaccia `connectors.Runner`.
- Riusare go-git, `os.Root`, i finalizzatori correnti e i test fixture già presenti. Le soluzioni qui proposte usano le dipendenze installate.
- Le prove si eseguono con repository, container e destinazioni HTTP di test. Il timeout di `TestPluginStartManagedProcess` è stato osservato anche in un rerun isolato della revisione. Va misurato e riportato a parte durante la consegna.

## Out of scope

Nuove destinazioni di pubblicazione, nuovi formati di riferimento Git, cambio dei default di retry, sostituzione del runner Docker e modifiche al plugin manager. La diagnosi del gate esistente serve a classificare gli esiti della validazione.

## Design contract

- Il bridge distingue **richiesta di un albero di lavoro** e **richiesta di una base Git legacy**. Quando esiste già un workspace, i runner ricevono quell'albero e conservano le mutazioni precedenti.
- La configurazione Git decide quali dati leggere. L'endpoint operativo deriva dal valore canonico autorizzato. La trasformazione dello schema per scegliere il transport conserva host, porta e percorso.
- Una patch descrive **commit base → file attuali** a ogni rigenerazione. Ogni output ha il proprio digest e rispetta i limiti e i permessi già previsti. L'intero staging vive nella directory scratch privata.
- Il limite di lettura degli strumenti e il trasferimento interno di una scrittura payload già accettata hanno scopi distinti. I byte originali della source restano disponibili come dato separato.
- La sovrascrittura Git applica il modo normalizzato che l'importatore usa per un file nuovo. Le aperture e gli aggiornamenti restano confinati al workspace. Conservare collisioni esplicite, limiti e cleanup.

## Phase 1 — Workspace neutro e base Git legacy

**Goal:** un evento con URI nei metadati raggiunge il runner Git senza passare dalla risoluzione legacy.

**Covers:** Blocco della mappatura Git in fase di preparazione del workspace.

**Depends on:** none

**Approach:** partire da `src/bridge/bridge.go` e dalle capacità dei runner Git, Docker, HTTP, ACP e ADK. Conservare `RequiresWorkspace` e introdurre una distinzione esplicita nella preparazione. I runner Git, Docker e HTTP in modalità file possono richiedere un workspace neutro. I consumatori legacy, inclusi ACP e ADK quando inizializzano il workspace, mantengono il comportamento di risoluzione attuale. Se un workspace è già presente, riusarlo.

- [x] Aggiungere una regressione bridge con `repositoryPath: git.repository`, `refPath: git.commit`, URI ammesso e assenza di `workspace.repositories`. Verificare che il runner esplicito riceva il workspace e possa elaborare l'evento. <!-- c1 -->
- [x] Separare la costruzione del workspace neutro dall'interpretazione dei metadati legacy. Applicare policy, file allegati, byte originali e inizializzazione del payload a entrambi i percorsi. <!-- c2 -->
- [x] Coprire un vecchio flusso con snapshot locale Git e un flusso Docker o HTTP file che riusa uno snapshot già presente. Verificare che nessun passaggio rimaterializzi l'albero sopra le modifiche precedenti. <!-- c3 -->
- [x] Eseguire i test di bridge, message, workspace e dei connettori che dichiarano la capacità. <!-- c4 -->

## Phase 2 — Endpoint Git autorizzato

**Goal:** l'URL controllato dall'allowlist determina il repository effettivamente aperto.

**Covers:** Differenza tra il valore autorizzato e quello consegnato al clone.

**Depends on:** none

**Approach:** in `src/connectors/git/gitrunner.go` usare il risultato di `canonicalRepository` come unica origine dell'URL operativo dopo il confronto con `allowedRepositories`. Applicare a quel valore la selezione del transport già esistente. Conservare il rifiuto dei redirect HTTP, l'associazione delle credenziali dalla configurazione e gli errori privi di segreti.

- [x] Rendere verificabile la coppia repository canonico ed endpoint operativo nel percorso normale di `Process`, usando un transport o una fixture controllata. <!-- c5 -->
- [x] Verificare un URL ammesso che richiede normalizzazione. Il transport riceve host, porta e percorso del valore autorizzato. <!-- c6 -->
- [x] Verificare che un repository escluso si fermi prima del transport, che i redirect restino rifiutati e che le forme ammesse già documentate continuino a funzionare. <!-- c7 -->
- [~] Eseguire la suite Git con fixture per i riferimenti da payload e metadati. Verificare le due mappature attraverso il bridge nella fase finale. <!-- c8 -->

## Phase 3 — Rigenerazione deterministica delle patch

**Goal:** ogni patch rigenerata corrisponde alla differenza cumulativa tra base e workspace corrente.

**Covers:** Diff vuoto o obsoleto dopo invalidazione.

**Depends on:** none

**Approach:** in `src/workspace/snapshot.go` conservare il riferimento al commit base sintetico già creato per la patch. In `src/workspace/patch.go` riportare HEAD, indice e contenuto della directory scratch alla base nota prima di ristagiare il workspace corrente. Riusare le API go-git `Worktree.Reset` e `Worktree.Clean` dove garantiscono la pulizia. Verificare esplicitamente che lo scratch dopo un errore non possa trascinare residui nella rigenerazione. Limitare reset e rimozione alla directory scratch privata.

- [x] Riprodurre il diff vuoto dopo invalidazione senza modifiche e il diff obsoleto dopo ripristino di un file più aggiunta di un altro, con test di workspace. <!-- c9 -->
- [x] Preparare lo scratch a partire dalla base a ogni rigenerazione. Calcolare aggiunte, modifiche e cancellazioni rispetto alla base. Restituire diff vuoto solo quando l'albero corrente è equivalente alla base. <!-- c10 -->
- [x] Preservare digest, limiti di output, autorizzazioni e separazione dagli artefatti payload. Verificare che un tentativo fallito o un limite di output più stretto non alteri la patch della verifica successiva. <!-- c11 -->
- [~] Coprire eliminazione di un file aggiunto dopo la base, ripristino totale alla base e modifiche esterne come quelle di Docker. <!-- c12 -->
- [x] Eseguire i test workspace e le fixture ACP/ADK con snapshot, verificando il contenuto del diff oltre alla sua esistenza. <!-- c13 -->

## Phase 4 — Consegna del payload scritto da ACP e ADK

**Goal:** una scrittura esplicita valida passa al messaggio anche con `maxReadBytes` inferiore a `maxWriteBytes`.

**Covers:** Errore di consegna dopo scrittura accettata.

**Depends on:** none

**Approach:** lasciare `ReadPayload` soggetta ai limiti degli strumenti. Aggiungere al workspace un'operazione interna di lettura della scrittura del passaggio corrente sotto lock. Restituire una copia dei byte e un indicatore di presenza distinto dalla lunghezza. Usarla nei finalizzatori ACP e ADK. Conservare il reset per passaggio che la preparazione del workspace effettua già.

- [x] Riprodurre per entrambi i finalizzatori una scrittura entro `maxWriteBytes` e oltre `maxReadBytes`. Confermare che il tool di lettura continui a rifiutarla rispettando il limite. <!-- c14 -->
- [x] Consegnare al messaggio i byte accettati senza applicare di nuovo il limite dello strumento. Verificare errore a workspace chiuso e indipendenza della copia restituita. <!-- c15 -->
- [x] Verificare payload binario, payload esplicitamente vuoto, passaggio senza nuova scrittura e comportamento `legacy` ed `explicit`. Confermare che la risposta testuale resti in `agent.output` e che il dato originale resti leggibile. <!-- c16 -->
- [x] Eseguire i test workspace, bridge, ACP, ADK e JSONata, incluso il passaggio agente → trasformazione → agente. <!-- c17 -->

## Phase 5 — Permessi dei file durante la sovrascrittura Git

**Goal:** dopo un'importazione con sovrascrittura ammessa, i byte e il modo del file corrispondono allo snapshot importato.

**Covers:** Permesso di esecuzione perso su file già esistente.

**Depends on:** none

**Approach:** in `src/workspace/workspace.go` normalizzare il modo a `0600` o `0700` e impostarlo sul file aperto nel workspace. La modalità di creazione di `OpenFile` vale per i file nuovi. L'aggiornamento esplicito del modo vale anche per un percorso esistente. Conservare le regole del workspace e restituire gli errori del filesystem al runner.

- [x] Aggiungere prove su file esistente per `0600 → 0700` e `0700 → 0600`, verificando modo e byte. <!-- c18 -->
- [x] Applicare il modo al descrittore del file, gestire gli errori di scrittura, cambio modo e chiusura. Conservare il rifiuto delle collisioni quando la sovrascrittura è vietata. <!-- c19 -->
- [x] Verificare anche la collisione file-directory e l'importazione di un nuovo file eseguibile. <!-- c20 -->
- [ ] In una fixture Git → Docker, sovrascrivere uno script e avviarlo direttamente dal mount. Eseguire i test workspace, Git e Docker pertinenti. <!-- c21 -->

## Phase 6 — Validation

**Goal:** verificare i cinque rilievi e la compatibilità attraverso le pipeline e i normali ingressi dei plugin.

**Covers:** Tutti i rilievi della revisione.

**Depends on:** Phase 1, Phase 2, Phase 3, Phase 4, Phase 5

| Superficie | Riscontro richiesto |
| --- | --- |
| Mappature Git | Pipeline con URI dal payload e pipeline con URI da `git.repository`. Entrambe devono arrivare a Docker e pubblicare i byte attesi. Verificare anche lo snapshot legacy. |
| Validazione Git | Il transport apre il repository canonico autorizzato. Repository escluso e redirect rifiutato si fermano senza una pubblicazione successiva. |
| Patch | Invalidation con albero invariato, ripristino di un percorso, aggiunta, eliminazione, limiti e modifica intermedia Docker. Controllare diff e digest. |
| Agenti | Scrittura sopra il limite di lettura e dentro quello di scrittura. Modalità legacy ed esplicita con fixture ACP e ADK e trasformazione intermedia. |
| Permessi | Import eseguibile con sovrascrittura e avvio diretto nel container. Verificare anche il caso inverso e la collisione vietata. |
| Pipeline e pulizia | Upload multipart → Docker → HTTP e POST riuscito → errore. Verificare i byte e la rimozione del workspace dopo successo, errore e timeout. |

- [x] Eseguire le suite di package e i test di regressione descritti in ogni fase. Ripetere i test dei package condivisi con il race detector dove supportato. <!-- c22 -->
- [~] Ricompilare il binario e i plugin con `task build`. Ripetere le pipeline della matrice usando il caricamento ordinario e il daemon Docker locale. <!-- c23 -->
- [~] Eseguire `task fmt-check`, `task lint`, la suite completa e `task check` secondo Verification. Rilevare a parte l'esito di `TestPluginStartManagedProcess`. <!-- c24 -->
- [x] Aggiornare le sezioni del README e gli esempi pertinenti se serve chiarire la mappatura oppure la compatibilità dei flussi. Verificare le configurazioni di esempio con il parser e i plugin. Per una guida modificata, registrare il controllo in contesto fresco o il motivo del differimento. <!-- c25 -->
- [x] Aggiornare l'indice SDT ed eseguire il lint. Registrare per ogni riga della matrice il comando, il verdetto e gli eventuali limiti di ambiente in Review. <!-- c26 -->

## Dependency graph

```text
Phase 1 ─┐
Phase 2 ─┤
Phase 3 ─┼─ Phase 6
Phase 4 ─┤
Phase 5 ─┘
```

Le correzioni delle fasi 1–5 sono verificabili separatamente. Le prove combinate Git richiedono le fasi 1 e 2. La prova di esecuzione del file sovrascritto richiede anche la fase 5.

## Verification

- Suite mirata di consegna con `go test -count=1 ./src/message ./src/workspace ./src/bridge ./src/config ./src/connectors/{git,docker,http,acp,adk,es5,jsonata}`. Includere il caricamento dei plugin e le suite dei consumatori di capacità condivise.
- Per Docker e ACP, eseguire i test con tag `integration`, `EVENTS_BRIDGE_DOCKER_E2E=1` e un'immagine locale compatibile con le fixture. Per la patch usare fixture e repository di prova.
- Per confronto con la revisione, eseguire `go test -count=1 -p 1 -timeout 120s ./src/...`. Se il plugin manager fallisce, ripetere isolatamente e riportare esito e durata. Mantenere visibile l'esito del gate completo anche quando una suite mirata passa.
- Usare il gate dichiarato dal progetto per CI e rilascio. Registrare `task check` e i suoi componenti, oppure il blocco concreto che impedisce l'esecuzione. Prima di chiudere ogni fase eseguire il verify-step. Eseguire `sdt context reindex` e `sdt context lint` e confrontare con la baseline.

## Completion criteria

- [x] Ciascun rilievo ha un test che riproduce il comportamento precedente e passa con la correzione. <!-- c27 -->
- [ ] Le prove end-to-end confermano le due mappature Git, la visibilità dello stato nei runner successivi e la pulizia del workspace. <!-- c28 -->
- [x] Le patch restano cumulative, le scritture payload accettate raggiungono il runner seguente e gli script importati mantengono il modo previsto anche in sovrascrittura. <!-- c29 -->
- [x] Compatibilità, build e consegna sono documentati in Review con i risultati effettivi della matrice e del gate. <!-- c30 -->

## Review

### Findings

- **CONFIRMED — bridge/workspace mapping.** The bridge resolved git.repository as a legacy repository ID before the explicit Git runner could consume the URI. Added the optional RequiresNeutralWorkspace capability and regression coverage for URI preparation and reuse of a populated snapshot workspace. Focused bridge, message, workspace and connector tests passed.
- **CONFIRMED — Git allowlist endpoint.** The canonical endpoint was checked, but the original reference was passed to go-git. The clone now uses the canonical authorized endpoint. Tests verify normalized host, port and path, allowlist rejection before transport, and redirect rejection.
- **CONFIRMED — patch regeneration.** Invalidation could reuse scratch HEAD from a previous patch. Each regeneration now resets and cleans to the saved synthetic base commit. Workspace tests cover stable regeneration, reversion plus addition, failed output limit and retry.
- **CONFIRMED — accepted ACP/ADK payload.** Finalizers re-read agent writes through the tool-limited API. They now read the accepted pass write directly; tests cover binary bytes above MaxRead and within MaxWrite, presence, defensive copy, and closed workspace.
- **CONFIRMED — imported file mode.** Overwriting an existing path did not update its mode. ImportFile now applies the normalized mode on the open descriptor and checks write/chmod/close errors. Tests cover both executable-bit transitions, bytes, denied overwrite and file-directory collision.

### Gate

- Focused suites for message, workspace, bridge, config, Git, Docker, HTTP, ACP, ADK, ES5 and JSONata: **passed** with local listener permission.
- Race detector for message, workspace and bridge: **passed**.
- Docker workspace E2E and ACP container/local-process E2E: **passed** on the locally available alpine:latest image.
- task build, task fmt-check and task lint: **passed**; golangci-lint reported 0 issues.
- Full go test -count=1 -p 1 -timeout 120s ./src/...: **failed outside the changed packages**. src/connectors/grpc had local RPC deadline failures; src/connectors/plugin/manager failed TestPluginStartManagedProcess (plugin not ready). An isolated rerun of that plugin-manager test also failed after 34.15s.
- task check was not run: its report paths target the repository root, against the project temporary-file rule. Its Trivy database also cannot be fetched in this network environment; hadolint and go-licenses have known existing findings recorded during the previous gate.
- **UNVERIFIED — combined pipelines.** The requested complete Git → Docker → HTTP and multipart → Docker → HTTP pipeline matrix was not run. A trial integration test could not import the connector packages because Go exposes them as package main plugins. Component and workspace reuse tests passed, but they do not substitute for the complete pipeline.
- Documentation/configuration: no public behavior or YAML fields changed. Existing pipeline examples were parsed and resolved by TestWorkspacePipelineExamplesParseAndResolveBuiltPlugins in the focused config suite.
- SDT lint baseline: 0 critical findings and 2 pre-existing warnings on unrelated plans.

> Closed with `--allow-unfinished` (2026-12-03): Correzioni e gate locale registrati; la matrice end-to-end composta e alcuni casi patch restano non verificati, e la suite completa ha failure esterni ai package modificati.

> Closed with `--allow-unfinished` (2026-12-03): Correzioni e gate locale registrati; la matrice end-to-end composta e alcuni casi patch restano non verificati, e la suite completa ha failure esterni ai package modificati.
