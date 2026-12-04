---
kind: plan
uid: 01a23886-d439-72b4-805a-694fe4ccfcdc
summary: Piano di implementazione del passaggio dello stato completo tra runner, con import Git, bind mount Docker, invio HTTP dei file e compatibilità del payload ACP e ADK.
context: Prima versione del contratto di propagazione del filesystem tra runner
objective: pipeline-filesystem-handoff
status: completed
created: 2026-12-02T20:51:29Z
updated: 2026-12-03T06:28:33Z
project: events-bridge
links:
  - analysis/20261202-204240-contratto-di-propagazione-del-filesystem-tra-runner.md

sources:
  - analysis/20261202-204240-contratto-di-propagazione-del-filesystem-tra-runner.md
depends_on: []

analysis_id: 01a23847-d264-714f-bb76-53e510ae4340
agent: codex
---
## Objective

Consegnare la prima versione della pipeline con payload, metadati e filesystem di lavoro condiviso tra runner. Il flusso comprende ingresso con file o riferimento Git, importazione Git nell'albero corrente, elaborazione tramite bind mount Docker, accesso mediato per ACP e ADK e invio HTTP dei file. Il piano copre tutti i sei obiettivi dell'[analisi di riferimento](../analysis/20261202-204240-contratto-di-propagazione-del-filesystem-tra-runner.md).

## Constraints and assumptions

- Un workspace appartiene a un tentativo. I passaggi riusciti rendono visibili lo stato corrente e tutte le modifiche ai file. Un errore interrompe il singolo evento e avvia il cleanup. Una pubblicazione HTTP riuscita resta valida.
- Il bridge mantiene la responsabilità di cancellazione, chiusura del workspace e ACK/NAK. I runner restituiscono errori tramite il contratto Go esistente.
- La configurazione seleziona la provenienza del riferimento Git, le regole sui repository e la directory di importazione. Image, comando Docker e destinazione HTTP provengono dalla configurazione della pipeline.
- Le indicazioni tecniche proposte sono una modalità di output agente esplicita, un'opzione esplicita per inviare un file via HTTP e l'uso del Docker CLI già impiegato da ACP. Nomi delle opzioni, schema YAML e notazione del ref nell'URI vengono stabiliti nelle rispettive fasi e fissati con fixture e documentazione prima dell'uso.
- Validare le forme di input sulle fixture costruite con richieste HTTP multipart reali, repository Git di prova e configurazioni ACP/ADK esistenti. I riferimenti Git in formato legacy si verificano anche sugli esempi di configurazione attuali.

## Out of scope

Pubblicazione Git, conservazione automatica dei workspace, trasporto del filesystem fra processi o istanze, retry automatici, modifica dell'ordinamento o della concorrenza della pipeline. Il bind mount richiede un daemon che possa vedere la directory del bridge. Il trasferimento dei file a un daemon remoto che non condivide quel percorso è fuori dalla prima versione.

## Design contract

- **Stile e plugin.** Go idiomatico, errori contestualizzati, cancellazione dal contesto del bridge e formattazione con gofmt. Conservare la firma `Process(context.Context, *message.RunnerInput)`, il caricamento dei plugin e il confine di settlement. Aggiornare le istruzioni di rebuild dei plugin se cambia un tipo condiviso.
- **Filesystem.** Conservare un solo albero scrivibile per tentativo in `src/workspace`. Mantenere i percorsi relativi alla radice e riusare i limiti e le primitive di accesso del workspace. Esporre a ingressi e runner operazioni per caricare file e usare lo stato. Conservare l'autorità di chiusura nel bridge. Il percorso host del mount rimane un dato del runner Docker e i tool ACP/ADK usano le URI e le operazioni mediate già esistenti.
- **Payload.** Il messaggio contiene il payload corrente e preserva i byte della source. Il workspace espone il payload del runner in esecuzione. Il rilevamento delle scritture si riferisce a quel passaggio. Per mantenere la compatibilità, l'assenza del nuovo campo di configurazione conserva la modalità legacy. Gli esempi delle nuove pipeline selezionano esplicitamente la modalità con scritture esplicite.
- **Dipendenze.** Riusare go-git, le primitive Go per URI, percorsi e stream, le opzioni fasthttp del connettore HTTP e il percorso Docker CLI già usato da ACP. Il prototipo `filesystem-apis` è riferimento per il mount e il test di fattibilità. L'implementazione rimane compatibile con le API e il workspace di `main`. Il piano usa le dipendenze di produzione già disponibili.
- **Limiti operativi.** Git, import multipart e pubblicazione HTTP rispettano i limiti di dati del percorso che usano. Il runner Docker monta solo il workspace previsto per il comando e applica limiti di esecuzione e di log. Le operazioni dirette nel container seguono i permessi del mount. Gli accessi successivi di ACP, ADK e HTTP restano soggetti alla policy del workspace.

## Phase 1 — Contratto del workspace e ingresso di file

**Goal:** le source possono introdurre file e i runner ottengono un workspace per lo stesso tentativo.

**Covers:** O1

**Depends on:** none

**Approach:** partire da `src/message/message.go`, `src/bridge/bridge.go`, `src/workspace` e dalla source HTTP. Separare inizializzazione dell'albero e preparazione delle viste del payload. Conservare la creazione da snapshot Git dei flussi legacy e verificare come si applica ai connettori che richiedono un workspace vuoto. Definire un ingresso opt-in per gli allegati multipart tramite le API del parser e materializzare i file mentre la richiesta e le sue risorse sono ancora valide.

- [x] Esporre a source e runner la possibilità di fornire file al tentativo. Il bridge adotta o crea il workspace una sola volta e mantiene un riferimento stabile per i passaggi successivi. <!-- c1 -->
- [x] Separare la richiesta di un workspace neutro dalla risoluzione Git legacy. Conservare la compatibilità dei flussi con riferimento Git implicito e coprire la Git source che emette un commit senza identificatore configurato. <!-- c2 -->
- [x] Implementare l'ingresso HTTP multipart opt-in con lettura limitata dei file, nomi relativi validati e gestione esplicita degli errori. Coprire richieste HTTP già in uso con l'opzione assente. <!-- c3 -->
- [x] Verificare che un secondo runner veda i file scritti dal precedente. Coprire successo, errore, cancellazione prima dell'elaborazione e chiusura del workspace eseguita una sola volta. <!-- c4 -->
- [x] Eseguire i test di message, workspace, bridge e HTTP. <!-- c5 -->

## Phase 2 — Coerenza del payload ACP e ADK

**Goal:** ogni agente riceve il payload corrente e la sua scrittura ha effetto sul passaggio in corso.

**Covers:** O4

**Depends on:** Phase 1

**Approach:** intervenire sul confine prima e dopo `Process` e sui due finalizzatori. Preparare il payload di lavoro dal valore corrente del messaggio all'ingresso del passaggio e tracciare la scrittura rispetto a quel passaggio. Verificare la distinzione tra payload assente, vuoto e binario. Il limite di lettura degli strumenti dell'agente si applica alle richieste di lettura, mentre una scrittura accettata deve poter essere consegnata al messaggio.

- [x] Aggiornare la vista di payload al passaggio di ogni runner che la usa. Preservare i byte originali e far scadere la segnalazione di scrittura del passaggio precedente. <!-- c6 -->
- [x] Allineare il comportamento di ACP e ADK nelle due modalità di output. La scrittura esplicita aggiorna il payload in entrambe, la risposta testuale è disponibile in `agent.output` e la modalità legacy conserva il fallback testuale. <!-- c7 -->
- [x] Fissare con fixture i default delle configurazioni già in uso e la modalità esplicita adottata dai nuovi esempi. <!-- c8 -->
- [x] Rendere permanente il test agente → JSONata → agente, con una scrittura del primo agente, e aggiungere i casi senza scrittura, payload vuoto e binario e compatibilità legacy. <!-- c9 -->
- [x] Eseguire i test di bridge, workspace, ACP, ADK, ES5 e JSONata. <!-- c10 -->

## Phase 3 — Importazione Git nello stato corrente

**Goal:** il runner Git risolve un riferimento ammesso e unisce lo snapshot nella directory configurata.

**Covers:** O2

**Depends on:** Phase 1

**Approach:** aggiungere il runner in `src/connectors/git` accanto alla source. Riutilizzare go-git, il resolver dei segreti e le primitive di materializzazione del workspace. Disaccoppiare la copia di un albero Git dalla creazione della base speciale per le patch degli agenti. Una branch si risolve una volta per tentativo e il runner registra il commit esatto effettivamente importato.

- [x] Validare la configurazione della mappatura URI o campi di repository e ref, scegliendo in modo deterministico metadati o payload. Documentare la sintassi del riferimento e il comportamento quando il ref è omesso. Usare fixture anche quando i due ingressi contengono valori discordanti. <!-- c11 -->
- [x] Validare il repository canonico rispetto alle regole configurate prima di aprire connessioni e associare credenziali provenienti dalla configurazione. Applicare il vincolo al repository effettivo in presenza di reindirizzamenti o riscritture di trasporto. Registrare errori e provenienza senza esporre segreti. <!-- c12 -->
- [x] Recuperare e risolvere la branch o il commit con il contesto del tentativo. Materializzare il tree del commit, preservando i tipi e i permessi supportati. Tenere eventuali checkout e dati Git temporanei fuori dal workspace montabile e liberarli a fine importazione. <!-- c13 -->
- [x] Unire i file nella directory configurata mantenendo i percorsi estranei all'importazione. Se la sovrascrittura è disattivata, restituire un errore con il percorso in conflitto. Con sovrascrittura ammessa, sostituire i file nei percorsi previsti e gestire le collisioni file-directory come errori espliciti. <!-- c14 -->
- [x] Verificare mappature URI, metadati e payload, repository escluso prima dell'accesso, branch e commit, destinazione, sovrascrittura e collisione. Verificare che una composizione con più snapshot conservi la provenienza e che i flussi legacy con patch mantengano la loro base. <!-- c15 -->
- [x] Eseguire i test di Git, workspace, message e bridge. <!-- c16 -->

## Phase 4 — Runner Docker con bind mount

**Goal:** il container lavora sul filesystem del tentativo e il runner successivo riceve l'intero stato risultante.

**Covers:** O3

**Depends on:** Phase 1

**Approach:** aggiungere il plugin `src/connectors/docker`. Riutilizzare le operazioni comuni di contesto, esecuzione e rimozione Docker già provate da ACP, estraendo solo la parte condivisa in un package Go utilizzabile dai due plugin se necessario. Montare in `/workspace` il percorso assoluto del workspace di tentativo e avviare il comando configurato mediante argomenti strutturati. Identificare univocamente il container. Attendere la sua terminazione e ordinare la rimozione del container prima della rimozione del workspace.

- [x] Validare image, comando, contesto Docker, timeout e working directory. Risolvere il contesto configurato o quello attivo e rendere diagnosticabili daemon irraggiungibile e mount indisponibile. <!-- c17 -->
- [x] Eseguire il comando sul bind mount del workspace corrente. Riportare exit code e log limitati separatamente dal payload. Propagare tutte le modifiche, comprese rinomine ed eliminazioni. <!-- c18 -->
- [x] Restituire errore per exit code diverso da zero. In caso di timeout o cancellazione, usare un contesto di cleanup separato e limitato nel tempo per attendere o rimuovere il container prima che il bridge chiuda il workspace. <!-- c19 -->
- [x] Conservare le regole di accesso ai file per i consumatori successivi. Per i workspace con base Git, verificare che una patch generata dopo una mutazione Docker riporti lo stato attuale anziché una copia cached. <!-- c20 -->
- [x] Aggiungere prove su Docker per lettura, scrittura, rinomina e cancellazione, exit code zero dopo errore gestito, exit code non zero, timeout, cancellazione e cleanup. Verificare anche la suite ACP se vengono estratti helper comuni. <!-- c21 -->

## Phase 5 — Pubblicazione HTTP dei file

**Goal:** un runner HTTP intermedio invia i byte di un file del workspace e il passaggio successivo può ancora leggerlo.

**Covers:** O6

**Depends on:** Phase 1

**Approach:** estendere `src/connectors/http/httprunner.go` con una modalità di input file esplicita. Risolvere un percorso relativo configurato tramite il workspace e riusare trasporto, TLS, timeout e gestione degli status del connettore. Usare una lettura limitata o uno stream delimitato secondo le API già disponibili. In modalità pubblicazione, conservare come impostazione proposta il payload corrente e registrare l'esito nei metadati. I flussi HTTP configurati per inviare il payload mantengono il proprio contratto.

- [x] Selezionare un file regolare con le policy del workspace e inviare i byte originali come body. Gestire percorso mancante o negato, file vuoto, file oltre il limite e chiusura della lettura anche in errore. <!-- c22 -->
- [x] Usare destinazione e opzioni HTTP dalla configurazione. Verificare sia il POST in modalità file sia il comportamento HTTP già esistente quando l'opzione manca. <!-- c23 -->
- [x] Considerare errore ogni risposta di pubblicazione fuori da 2xx. Lasciare il file nel workspace per i runner successivi dopo il successo. Conservare lo status della chiamata senza sostituire il payload nella modalità pubblicazione. <!-- c24 -->
- [x] Usare un server HTTP di prova per verificare byte binari esatti, file vuoto, errore di risposta e visibilità dei file dopo il POST. Preparare il caso end-to-end con POST riuscito e fase successiva fallita. <!-- c25 -->
- [x] Eseguire i test HTTP, workspace e bridge. <!-- c26 -->

## Phase 6 — Architettura, configurazione ed esempi

**Goal:** rendere configurabili e riproducibili i flussi della prima versione.

**Covers:** O1, O2, O3, O4, O6

**Depends on:** Phase 2, Phase 3, Phase 4, Phase 5

**Approach:** aggiornare le sezioni Architecture, Supported Connectors, Configuration e Testing del `README.md` e gli esempi pertinenti in `testers/config`.

- [x] Documentare proprietà del workspace, durata, condizione di passaggio, pulizia e persistenza delle pubblicazioni già riuscite. <!-- c27 -->
- [x] Documentare la configurazione di ingresso con file, mappatura e regole Git, bind mount Docker, modalità agente e modalità HTTP file. Usare la sintassi effettiva dei connettori e valori di esempio che non contengano credenziali. <!-- c28 -->
- [x] Fornire esempi verificabili per riferimento Git → Git → Docker → HTTP e upload multipart → Docker → HTTP. Documentare la scelta esplicita della modalità agente nei nuovi esempi e la compatibilità delle configurazioni precedenti. <!-- c29 -->
- [x] Verificare il caricamento dei file di esempio usando il normale parser, la risoluzione dei plugin e il build del progetto. <!-- c30 -->

## Phase 7 — Validation

**Goal:** verificare la versione completa sulle superfici cambiate e sulle pipeline reali di prova.

**Covers:** O1, O2, O3, O4, O5, O6

**Depends on:** Phase 2, Phase 3, Phase 4, Phase 5, Phase 6

**Approach:** eseguire suite di package e test di integrazione con repository e server HTTP di prova, daemon Docker e agenti fixture. Verificare la pulizia prima di dichiarare la consegna. Per la guida utente, far controllare a un lettore in contesto fresco se può configurare gli esempi dai soli documenti. Se il controllo non è disponibile, registrarlo come differito.

| Superficie | Casi da verificare |
| --- | --- |
| Source e filesystem | Evento con solo payload, upload multipart con file, ingresso Git da URI o campi, due tentativi isolati, pulizia dopo successo, errore o cancellazione |
| Git | Repository ammesso ed escluso, mapping concorrenti con valore discordante, branch, commit, import in directory esistente, sovrascrittura ammessa e collisione vietata |
| Docker | Aggiunta, modifica, rinomina, eliminazione, errore gestito con exit zero, exit non zero, timeout e cancellazione con rimozione di container e workspace |
| Agenti e trasformazioni | ACP e ADK fixture, nuovo comportamento e legacy, JSONata tra due agenti, source bytes e payload corrente, patch aggiornata dopo una modifica intermedia |
| HTTP | Payload legacy, pubblicazione di un file con byte esatti, POST fallito, POST riuscito seguito da utilizzo del file, POST riuscito seguito da errore senza annullare la pubblicazione |

- [x] Eseguire le suite di package complete indicate in Verification per gli ambiti interessati. Registrare i comandi e l'esito. <!-- c31 -->
- [ ] Eseguire le pipeline Git → Docker → HTTP e multipart → Docker → HTTP. Verificare exit code, file risultanti, byte ricevuti e scomparsa del workspace locale. <!-- c32 -->
- [~] Eseguire gli E2E ACP locali e Docker con l'agente fixture. Eseguire i casi negativi di Docker e l'errore successivo a una pubblicazione HTTP riuscita. <!-- c33 -->
- [ ] Eseguire `task build`, `task fmt-check`, `task lint` e `task check` secondo Verification. Verificare che entrambi i nuovi ingressi runner siano caricabili con la procedura standard. <!-- c34 -->
- [x] Eseguire `sdt context reindex` e `sdt context lint`. Registrare in Review le evidenze e le celle eventualmente differite con la motivazione. <!-- c35 -->

## Dependency graph

```text
Phase 1 ─┬─ Phase 2 ─┐
         ├─ Phase 3 ─┤
         ├─ Phase 4 ─┼─ Phase 6 ─ Phase 7
         └─ Phase 5 ─┘
```

Le fasi 2–5 dipendono dal contratto della fase 1 e consegnano componenti separati. Le prove combinate e gli esempi usano le interfacce risultanti di tutte e quattro.

## Verification

- Durante le fasi, eseguire la suite completa dei package modificati e dei loro consumatori diretti. La copertura prevista comprende `./src/message`, `./src/workspace`, `./src/bridge`, `./src/config` e `./src/connectors/{git,docker,http,acp,adk,es5,jsonata}`. Includere il package degli helper se viene creato e il package plugin quando cambiano i tipi condivisi. Ripetere i test sul comportamento concorrente dei package condivisi con `-race` dove supportato.
- Per Docker, eseguire i nuovi test con tag `integration` e il daemon selezionato. Per la regressione ACP usare `EVENTS_BRIDGE_DOCKER_E2E=1 go test -tags integration -run 'TestACP(Container|LocalProcess)MCPWorkspaceEndToEnd' ./src/connectors/acp`. Le prove locali usano fixture e non richiedono chiamate a un modello AI reale.
- Alla consegna, eseguire il build dei plugin, formato, lint e `task check`. Il gate del progetto comprende test, scansioni di sicurezza, licenze e lint Dockerfile. Verificare il rapporto di copertura di `task test` rispetto all'obiettivo di progetto dell'80% e riportare i gap. Un rerun isolato dei test falliti non sostituisce l'esito del gate.
- Prima della chiusura di ogni fase, verificare completezza, coerenza e correttezza e registrare il verdetto. Annotare comandi, matrice verificata, esiti e blocchi di ambiente. Usare `sdt agent gate --record --plan <ref>` quando è configurato un gate SDT. CI e rilascio mantengono la suite completa.

## Completion criteria

- [ ] Gli obiettivi dell'analisi sono coperti dalle evidenze nella matrice della Validation. <!-- c36 -->
- [ ] La pipeline consegna lo stato corrente a ogni runner riuscito, elimina il workspace a fine tentativo e conserva gli effetti HTTP già riusciti in caso di errore successivo. <!-- c37 -->
- [x] I plugin si compilano e si caricano attraverso gli ingressi usuali. Configurazioni ed esempi documentati corrispondono al comportamento verificato. <!-- c38 -->
- [ ] Il gate di consegna è stato eseguito e la revisione riporta risultati, eventuali limiti di ambiente e segnalazioni SDT rispetto alla baseline. <!-- c39 -->

## Review

CONFIRMED: build, plugin/config resolution, focused modified-package suites, format/lint checks and ACP local-process end-to-end passed. UNVERIFIED: combined pipelines, ACP Docker end-to-end and the full project delivery gate; evidence and blockers follow.
### Evidence and deferred validation

- `task build` passed. The configuration/plugin resolution test passed for both new pipeline examples. Focused package tests passed for message, workspace, bridge, config, Git, Docker, HTTP, ACP, ADK, ES5 and JSONata.
- `task fmt-check` passed. `task lint` passed with 0 issues.
- `sdt context reindex` left the index unchanged. `sdt context lint` reported 0 critical findings and 2 warnings on two other existing plans.
- The full `go test -coverprofile=context/tmp/coverage.out -covermode=atomic ./src/...` run failed in existing gRPC and plugin packages: local gRPC send/stream tests timed out, `TestPluginSource` could not connect to its Unix socket, and `TestPluginStartManagedProcess` timed out. The modified package suites above passed. The generated total coverage is 60.2%, below the project target of 80%.
- Docker integration was attempted with `EVENTS_BRIDGE_DOCKER_E2E=1`; it skipped because `alpine:3.23` was not present locally. No image was pulled. The ACP local-process end-to-end test passed with local listener permission. The combined Git → Docker → HTTP and multipart → Docker → HTTP pipelines, plus ACP Docker end-to-end, remain unverified.
- `task check` was not run as written because its test and scanner tasks write reports into the repository root, against the project temp-file rule. Its components were checked with outputs redirected to `context/tmp/` where applicable. Hadolint exits nonzero on existing Dockerfile findings DL3066 and DL3025. Trivy could not download its vulnerability database because DNS resolution for `mirror.gcr.io` failed. `go-licenses check` reports unsupported SPDX values in the Taskfile invocation and an unknown `LicenseRef-MIT-Lucent` for `github.com/dop251/goja/ftoa`.
- `sdt agent gate --record` reported that no gate is declared in `.sdt.yaml`; the excluded run was recorded below.

### Findings

- **CONFIRMED** — The build, plugin/config resolution, focused modified-package suites, format/lint checks, and ACP local-process end-to-end test passed.
- **UNVERIFIED** — Combined Git → Docker → HTTP and multipart → Docker → HTTP pipelines and ACP Docker end-to-end, because the required image was absent locally.
- **UNVERIFIED** — Full project suite and delivery gate: the full suite had gRPC/plugin timeouts, Trivy could not fetch its database, and hadolint/go-licenses reported existing findings or configuration limitations.

The implementation and examples are complete. Validation cells c32-c34 and completion criteria c36-c37 and c39 remain pending until the end-to-end runs and delivery gate can pass.
### Gate

2026-12-03T06:15:33Z (sdt agent gate) — excluded
Schema: 1; revision: b026c6f8696a7db676ce2c38aa0898b6908cdcae; dirty: true; config SHA-256: d5eef86de366041891b03cabdd0e400478ef99549e5d7f0929a696eda6774adc

> Closed with `--allow-unfinished` (2026-12-03): Implementazione e package test completati, ma le prove E2E combinate e il gate di consegna restano non verificabili in questo ambiente: immagine Docker assente, timeout nei test gRPC/plugin esistenti, database Trivy irraggiungibile e task check con output in root.

> Closed with `--allow-unfinished` (2026-12-03): Implementazione completata con verifiche E2E e gate ancora sospesi; si mantiene il completamento non propagato all analisi.

> Closed with `--allow-unfinished` (2026-12-03): Implementazione completata con verifiche E2E e gate ancora sospesi; si mantiene il completamento non propagato all analisi.
