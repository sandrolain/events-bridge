---
kind: plan
uid: 01a23c01-0a96-77d7-b2a8-253d11e85305
summary: Registra la suite HTTP, NATS Core e JetStream verificata e pianifica i flussi E2E di persistenza PostgreSQL e settlement Kafka.
context: Estensione dei test delle pipeline dopo l’integrazione degli scenari HTTP e NATS
objective: estensione-test-e2e-pipeline
status: completed
created: 2026-12-03T13:03:50Z
updated: 2026-12-03T14:57:17Z
project: events-bridge
links:
  - analysis/20261203-134817-estendere-i-test-end-to-end-delle-pipeline-events-bridge.md

sources:
  - analysis/20261203-134817-estendere-i-test-end-to-end-delle-pipeline-events-bridge.md
depends_on: []

analysis_id: 01a23bf2-cbd5-7d0e-94b0-09356ca8a3dd
---
## Objective

Consolidare la suite E2E degli eventi appena integrata e aggiungere i due flussi che verificano contratti distinti oltre alla risposta HTTP e NATS. PostgreSQL verifica lo stato persistente dopo una trasformazione. Kafka verifica il commit del consumer group rispetto all'esito della pipeline. Il piano deriva dall'[analisi sugli E2E](../analysis/20261203-134817-estendere-i-test-end-to-end-delle-pipeline-events-bridge.md).

## Baseline verificata

| Superficie | Risultato ottenuto |
| --- | --- |
| HTTP | Quattro scenari con plugin reali. Trasformazione JSONata con metadato e reply, filtro, JSON malformato e byte opachi. |
| NATS Core | Quattro scenari con server locale reale. Reply con payload finale, errore generico, evento one-way e richiesta elaborata con reply di successo disabilitato. |
| JetStream | Due scenari osservano il consumer del broker. L'ACK arriva dopo il successo della destinazione. Un HTTP 503 provoca una seconda consegna prima di AckWait e il successivo HTTP 204 permette il settlement. |
| Build condiviso | La nuova suite e quella Compose compilano binario e plugin con lo stesso helper. La suite Compose con le fixture esistenti ha superato i suoi dieci scenari standard. |

Il comando disponibile per la nuova suite è `task test-e2e-events`. Usa un broker NATS in processo di test e un ricevitore HTTP locale. Le prove qui registrate usano il caricamento reale dei plugin. La suite Compose resta un comando separato.

## Constraints and assumptions

- I test avviano il binario con configurazione reale e verificano l'esito dal client, dal broker o dal database. Usano identificativi e risorse isolati per esecuzione.
- Ogni suite avvia solo i servizi necessari. HTTP e NATS restano eseguibili senza Docker. Le suite PostgreSQL e Kafka richiedono un daemon soltanto quando invocate.
- Riusare il build condiviso in `testers/e2e/internal/bridgefixture` e le fixture dei connettori ove compatibili con il test di processo. Conservare plugin e toolchain Go coerenti con il binario.
- Preservare il contratto di settlement di ciascuna source. Una pubblicazione esterna già riuscita resta un effetto osservabile anche se un runner successivo fallisce.

## Out of scope

Combinazioni esaustive di source e runner, cambi al contratto di consegna o retry, equivalenza exactly-once, nuovi servizi AI, modifiche al codice di produzione. Le correzioni già individuate nella suite Compose e nella precedenza Git appartengono al lavoro del workspace. Il piano mantiene i task opt-in e non introduce un gate CI obbligatorio.

## Design contract

- Usare il task e2e come ingresso unico per ciascuna suite. I test classificano un prerequisito mancante, un errore infrastrutturale e una differenza di prodotto nei messaggi di errore.
- Aggiungere fixture solo per i comportamenti che richiedono un servizio reale. Per l'osservazione, preferire una query SQL o lo stato del consumer group a messaggi di log e attese fisse.
- Per i test Kafka, isolare topic di ingresso, topic di uscita, gruppo e partizione per scenario. Nei casi di errore usare un gruppo dedicato per rendere misurabile l'assenza del commit di quell'evento.
- Tenere la preparazione e il cleanup nello spazio del singolo test. Il test limita nel tempo avvio, attività e terminazione e conserva diagnosi per i fallimenti.

## Phase 1 — Portabilità e diagnostica della suite eventi

**Goal:** verificare la suite senza Docker anche nella piattaforma Linux usata dalla CI.

**Covers:** Copertura HTTP, NATS Core e JetStream con plugin reali, come proposto nell'analisi.

**Depends on:** none

**Approach:** partire da `testers/e2e/events` e dal task già integrato. Eseguire il comando in un ambiente Linux con la toolchain del progetto e confrontare gli esiti con quelli locali. Usare i log del bridge per distinguere build, readiness e fallimenti nelle asserzioni.

- [x] Eseguire `task test-e2e-events` su Linux. Verificare che il build dei plugin, i socket loopback e la terminazione dei processi funzionino anche senza daemon Docker. <!-- c1 -->
- [x] Ripetere la suite per osservare la stabilità del caso di reply disabilitato e della nuova consegna JetStream. Annotare tutte le durate e classificare eventuali timeout. <!-- c2 -->
- [~] Stabilire nella guida l'invocazione facoltativa da CI. Verificare il lint con tag `e2e` e lasciare separati i task per i diversi servizi. <!-- c3 -->

## Phase 2 — Stato persistente PostgreSQL

**Goal:** osservare con SQL il risultato di una pipeline HTTP con trasformazione e aggiornamento su conflitto.

**Covers:** Scenario PostgreSQL indicato nell'analisi.

**Depends on:** none

**Approach:** riusare i servizi PostgreSQL già impiegati dai test del connettore e configurare un database o schema privato per esecuzione. Compilare i plugin HTTP, JSONata e PostgreSQL, quindi avviare il bridge con una tabella nota e una politica di aggiornamento configurata. Verificare lo stato con un client SQL collegato alla stessa fixture.

- [x] Aggiungere una prova di creazione e aggiornamento tramite due eventi con la stessa chiave. Controllare che la riga contenga i valori trasformati e che la cardinalità rimanga una. <!-- c4 -->
- [x] Inviare un evento invalido. Verificare l'esito HTTP e l'assenza di modifiche alla riga già presente. <!-- c5 -->
- [x] Testare il cleanup della fixture in caso di fallimento e registrare i prerequisiti nel task dedicato. <!-- c6 -->

## Phase 3 — Settlement Kafka attraverso il bridge

**Goal:** correlare byte pubblicati, esito di destinazione e offset del gruppo osservabile sul broker.

**Covers:** Scenario Kafka indicato nell'analisi.

**Depends on:** none

**Approach:** riusare il broker di prova già presente nelle integrazioni Kafka e scegliere una fixture con startup riproducibile. Avviare il binario con i plugin del flusso. Il driver usa un client separato per produrre, attendere il risultato e leggere gli offset. Tenere separati i casi positivi e negativi e i relativi gruppi.

- [x] Provare trasferimento di un payload binario e della chiave supportata attraverso topic distinti, con controllo dell'offset a elaborazione conclusa. <!-- c7 -->
- [x] Provare un errore deterministico a valle con un gruppo isolato. Verificare la mancata pubblicazione e misurare il commit dell'offset per l'evento in prova. Riportare l'esito senza dedurre il comportamento di redelivery. <!-- c8 -->
- [x] Registrare tempi di readiness, osservazioni lato broker e cleanup. Rendere il caso invocabile con un task separato. <!-- c9 -->

## Phase 4 — Validation

**Goal:** verificare l'intera estensione senza perdere le coperture HTTP, NATS e workspace già disponibili.

**Covers:** Tutte le superfici incluse nel piano.

**Depends on:** Phase 1, Phase 2, Phase 3

| Superficie | Evidenza richiesta |
| --- | --- |
| HTTP e NATS | Suite eventi su piattaforme disponibili, status e reply, payload esatto e osservazioni consumer JetStream. |
| PostgreSQL | Valori e conteggi SQL dopo inserimento, aggiornamento e evento invalido. |
| Kafka | Output sul topic di destinazione, offset del gruppo e isolamento dei casi di errore. |
| Compatibilità | Suite Compose separata, formattazione, build, lint con tag appropriato e documentazione dei task. |

- [x] Eseguire le suite di package degli ambiti toccati e i task E2E della matrice. Registrare piattaforma, esiti impattati e fixture usate. <!-- c10 -->
- [x] Eseguire `task build`, `task fmt-check` e `task lint`. Verificare con il tag `e2e` i nuovi package. Registrare il full gate o gli impedimenti concreti al suo completamento. <!-- c11 -->
- [x] Verificare che le istruzioni consentano di avviare ogni suite da un ambiente pulito. Registrare un controllo della guida da contesto fresco oppure il motivo del differimento. <!-- c12 -->
- [~] Eseguire `sdt context reindex` e `sdt context lint` e riportare in Review il verdetto di ogni prova e il confronto con la baseline. <!-- c13 -->

## Verification

Ogni scenario deve dimostrare un risultato osservabile dal componente che possiede il contratto. Le prove negative verificano anche assenza di scritture, mancanza di commit oppure mancata pubblicazione dove il contratto lo prevede. I test dei connettori restano a copertura dei casi locali. Il gate completo continua a essere quello stabilito dal progetto.

## Completion criteria

- [x] Le suite per gli eventi, PostgreSQL e Kafka sono invocabili separatamente, con documentazione riproducibile. <!-- c14 -->
- [x] I risultati positivi e negativi sono verificati da client, SQL o broker, con cleanup dimostrato e senza ampliare i contratti di consegna. <!-- c15 -->
- [x] La revisione elenca i risultati effettivi della matrice, i controlli differiti e il gate di consegna. <!-- c16 -->

## Review

Baseline del 2026-12-03. `task test-e2e-events` ha superato dieci scenari su macOS in 16,82 s totali. `task test-e2e-workspace` ha superato i dieci scenari standard su Colima in 33,91 s. Il lint con tag `e2e` sui nuovi package eventi e helper ha riportato zero segnalazioni. PostgreSQL, Kafka e la verifica su host Linux appartengono a questo piano.

Passati anche il formato e il lint standard e la suite mirata di bridge, HTTP, JSONata, NATS e del ricevitore workspace. L'esecuzione di queste prove non include il gate integrale del progetto.


- SDT index and lint — **CONFIRMED**: `sdt context reindex` reported the markdown index skipped and JSON index unchanged. `sdt context lint` reported two derivably-completed plan warnings in unrelated 2026-11-29 plans.
- Lint baseline — **UNVERIFIED**: `sdt find context/lint-baseline.json` reported no baseline exists, so the two warnings cannot be compared against an accepted baseline. No baseline was written.
- Delivery gate declaration — **CONFIRMED**: `sdt agent doctor` reports no `gate:` in `.sdt.yaml`; `sdt agent gate --record` recorded that no gate is declared. The project delivery gate was run separately with `task check` and failed as recorded above.


### Findings

- Phase 1 — **CONFIRMED**: `task test-e2e-events` passed on macOS in 24.345 s; a separate `-count=3` run passed all three repetitions in 55.876 s. The same suite passed in a Go 1.27.4 Ubuntu 24.04 ARM64 container in 53.307 s without a Docker socket mounted.
- Phase 2 — **CONFIRMED**: `task test-e2e-postgresql` passed in 20.147 s. SQL observed the transformed upsert, one row for the repeated key, and no change after malformed JSON. The test terminated its private PostgreSQL container.
- Phase 3 — **CONFIRMED**: `task test-e2e-kafka` passed in 72.137 s. The success case observed exact payload bytes and key plus committed offset 1. The invalid event produced no output and no valid committed offset; no redelivery claim is made. The broker container was terminated.
- Compatibility — **CONFIRMED**: `task test-e2e-workspace` passed all 10 scenarios in 35.577 s. Focused package tests for bridge, HTTP, JSONata, PostgreSQL and Kafka passed.
- Build and standard checks — **CONFIRMED**: `task build`, `task fmt-check`, `task lint` and `go vet -tags=e2e ./testers/e2e/events` passed. `golangci-lint run --build-tags=e2e ./...` returned “no go files to analyze” for the test-only E2E packages, so the tagged golangci result remains **UNVERIFIED**.
- Full project gate — **CONFIRMED**: `task check` stopped at `task test`. `src/connectors/plugin/manager` failed in `TestPluginStartManagedProcess` with `failed to check status: rpc error: code = DeadlineExceeded desc = context deadline exceeded` after 34.15 s; an isolated rerun reproduced it. The task wrapper then reported `4:2: -eq: unary operator expected`. This package is outside the plan changes.
- Remaining gate stages — **CONFIRMED**: `task licenses` exited 0, but its configured license types were rejected as unknown and license metadata requests timed out. `task hadolint` failed on existing Dockerfile findings DL3066 and DL3025. Trivy reported one HIGH secret-pattern finding at ignored, untracked `bin/private_key.pem`; the file was not read and its provenance is outside this plan.
- Guide cold read — **CONFIRMED**: the README now gives separate task invocations, Docker prerequisites, CI job boundaries and opt-in status for each E2E suite.


- Timing addendum — **CONFIRMED**: the final PostgreSQL rerun passed in 21.803 s; SQL readiness was 0.912 s and fixture cleanup 0.306 s. The final Kafka rerun passed in 73.738 s; source/target topics became ready in 4.401 s and 2.101 s, and broker cleanup took 10.271 s.

### Gate

2026-12-03T14:46:54Z (sdt agent gate) — excluded
Schema: 1; revision: 4791954e49c55d187cb1c5a3cc60b0725f24f3d4; dirty: true; config SHA-256: d5eef86de366041891b03cabdd0e400478ef99549e5d7f0929a696eda6774adc

> Closed with `--allow-unfinished` (2026-12-03): Le suite e la documentazione sono consegnate; c3 resta non verificato per il lint golangci sui package solo test, c13 non può confrontarsi con una baseline inesistente, e task check si è fermato su TestPluginStartManagedProcess fuori ambito.

> Closed with `--allow-unfinished` (2026-12-03): Le suite e la documentazione sono consegnate; c3 resta non verificato per il lint golangci sui package solo test, c13 non può confrontarsi con una baseline inesistente, e task check si è fermato su TestPluginStartManagedProcess fuori ambito.
