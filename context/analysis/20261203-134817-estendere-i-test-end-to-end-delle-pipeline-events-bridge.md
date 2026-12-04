---
kind: analysis
uid: 01a23bf2-cbd5-7d0e-94b0-09356ca8a3dd
title: Estendere i test end-to-end delle pipeline Events Bridge
summary: Valuta il valore di E2E oltre il workspace, con priorità per risposte applicative, settlement del broker e scritture osservabili a destinazione.
context: Selezionare scenari rappresentativi per source, runner e tipi di evento già supportati
objective: estensione-test-e2e-pipeline
categories:
  - research
status: active
created: 2026-12-03T12:48:17Z
updated: 2026-12-03T12:49:23Z
project: events-bridge
links:
  - analysis/20261203-095501-ambiente-docker-compose-per-i-test-e2e-del-workspace.md
  - analysis/20261203-115505-verifica-indipendente-della-suite-workspace-e2e-su-docker-compose.md
  - analysis/20261127-203203-source-runner-settlement-boundaries.md

sources:
  - analysis/20261203-095501-ambiente-docker-compose-per-i-test-e2e-del-workspace.md
  - analysis/20261203-115505-verifica-indipendente-della-suite-workspace-e2e-su-docker-compose.md
  - analysis/20261127-203203-source-runner-settlement-boundaries.md
plans_ids:
  - 01a23c01-0a96-77d7-b2a8-253d11e85305
---
## Oggetto

Valutare quali test end-to-end aggiungere oltre alla suite Git, Docker e HTTP del workspace. Il risultato è informativo. La priorità va agli scenari in cui il binario completo produce un risultato che un test del singolo connettore non può osservare, come una risposta al chiamante, un ACK del broker dopo l'elaborazione o una riga effettivamente scritta a destinazione.

## Copertura esistente

| Superficie | Riscontro nel repository |
| --- | --- |
| Pipeline con file | La suite Compose compila il bridge e carica i plugin Git, Docker e HTTP reali. Confronta i byte pubblicati, verifica lo stato del workspace e copre timeout ed errori. La revisione precedente ha confermato 10 scenari standard su Colima e ha riprodotto limiti nella precedenza Git e nella pulizia dopo SIGTERM. [Suite workspace](../../testers/e2e/workspace/compose_test.go) · [Revisione Compose](20261203-115505-verifica-indipendente-della-suite-workspace-e2e-su-docker-compose.md) |
| NATS Core | I test request/reply usano un server NATS e invocano direttamente il settlement del messaggio. Le integrazioni coprono pub/sub, subject, queue group e riconnessione. Manca una prova che faccia decidere la risposta a un bridge configurato con una catena reale di runner. [Request responder](../../src/connectors/nats/natssource_test.go#L87) · [Integrazione NATS](../../src/connectors/nats/nats_integration_test.go) |
| Kafka e Redis | Kafka ha prove su source, runner e round trip contro un broker. Il round trip crea source e runner direttamente e invoca ACK nel test. Redis ha sia round trip su miniredis sia integrazioni con server reale, compresi gli stream con consumer group. [Kafka round trip](../../src/connectors/kafka/kafka_integration_test.go#L201) · [Redis con miniredis](../../src/connectors/redis/redis_e2e_test.go#L13) · [Integrazione Redis](../../src/connectors/redis/redis_integration_test.go) |
| Database e RPC | PostgreSQL ha test di integrazione separati per source, inserimento e aggiornamento su conflitto. MongoDB ha integrazioni per le operazioni del connettore. La source gRPC ha prove di invio singolo e streaming. [Source PostgreSQL](../../src/connectors/pgsql/pgsql_integration_test.go) · [Runner PostgreSQL](../../src/connectors/pgsql/pgsqlrunner_integration_test.go) · [MongoDB](../../src/connectors/mongodb/mongodb_integration_test.go) · [gRPC](../../src/connectors/grpc/grpcsource_test.go) |
| Esecuzione e plugin | ACP ha prove con agente fixture e workspace, anche in Docker. Il plugin gRPC gestito ha test su source, runner e processo. La suite Go ordinaria resta il posto adatto per la maggior parte degli errori di protocollo e dei casi di configurazione. Il task di integrazione esegue Kafka, Redis e PostgreSQL. [ACP](../../src/connectors/acp/acprunner_integration_test.go) · [Plugin](../../src/connectors/plugin/plugin_connector_test.go) · [Taskfile](../../taskfile.yaml#L120) |

## E2E consigliati

| Priorità | Source → runner → osservatore | Casi e risultato atteso | Costo relativo delle fixture |
| --- | --- | --- | --- |
| Alta | HTTP → JSONata → HTTP di prova | JSON valido con una trasformazione e un metadato verificabili. Un filtro su metadati esclude un evento alla destinazione. JSON errato interrompe il passaggio. In una configurazione `source.reply`, distinguere i byte pubblicati dal body e dallo status che il runner HTTP restituisce al chiamante. Prevedere anche un passaggio senza parser JSON per verificare byte opachi, inclusi NUL o UTF-8 non valido. | Basso. Bridge e ricevitore esistenti, con una risposta deterministica dalla destinazione per il caso reply. |
| Alta | NATS Core request → JSONata → risposta al requester | Con `source.reply` abilitato, il requester riceve il risultato finale. Un errore del runner restituisce il messaggio generico concordato. Una pubblicazione senza reply subject può essere osservata tramite un effetto controllato a valle. I test possono riusare il server NATS in processo di prova su TCP già presente nel repository. | Basso. Una fixture NATS locale, senza Gitea o Docker per questi casi. |
| Alta, dopo i casi di risposta | NATS JetStream → runner controllato → HTTP di prova | Su successo, osservare il settlement solo dopo la conclusione del runner. Su errore prima della pubblicazione, usare un consumer di prova con tentativi limitati e osservare tramite il broker la nuova consegna. L'oracolo comprende stato del consumer, identificativo dell'evento, tentativi e POST ricevuti. | Medio. Serve configurare stream e consumer isolati e controllare i tempi con condizioni osservabili. |
| Media | HTTP → JSONata → PostgreSQL | Inviare due eventi con la stessa chiave e osservare con SQL la riga risultante in una configurazione di aggiornamento su conflitto. Un evento invalido deve restituire l'errore previsto e lasciare intatta la riga. Vale quando il servizio usa Events Bridge anche per produrre stato persistente. | Medio. Riusa la fixture PostgreSQL già impiegata nelle integrazioni e tabelle isolate per esecuzione. |
| Media, quando il commit di offset è rilevante | Kafka → trasformazione → destinazione | Con topic di ingresso e uscita distinti, verificare valore binario, chiave e metadati previsti dal contratto concreto. Con un consumer group isolato, confrontare l'offset osservato dal broker con l'esito del runner. Isolare i casi di errore per evitare che un commit successivo confonda l'osservazione. | Alto rispetto ai primi casi. Richiede broker, topic, consumer group e diagnostica degli offset. |
| Mirata | gRPC o plugin gestito → runner → reply o destinazione | Aggiungere una sola pipeline rappresentativa quando occorre garantire compatibilità del caricamento, propagazione della risposta o shutdown. Il test deve avviare un processo reale e osservare il lato client. | Medio. Il lifecycle è già coperto in parte a livello di connettore e i timeout del plugin manager sono stati osservati nella revisione precedente. |

Le priorità derivano dalla differenza tra la copertura attuale e il comportamento osservabile, non da metriche di produzione. Il primo incremento consigliato è **HTTP e NATS Core**. JetStream aggiunge un contratto di consegna distinto e giustifica una seconda suite. PostgreSQL e Kafka hanno valore quando la prima integrazione da proteggere è rispettivamente una scrittura persistente o il commit degli offset. La stessa trasformazione dimostrativa può essere usata in più flussi per isolare il comportamento della source e della destinazione.

## Confini del contratto da verificare

- **Payload, filesystem e metadati.** Usare almeno un evento JSON e uno binario senza allegati nelle nuove prove. Il workspace, l'upload multipart e Git restano coperti dalla suite già dedicata. Verificare chiavi di correlazione e metadati esplicitamente selezionati dal connettore, perché i connettori non espongono tutti le stesse chiavi.
- **Risposta e consegna.** Una risposta HTTP, gRPC o NATS Core è osservabile dal chiamante. Un ACK JetStream va osservato sul consumer reale. I test devono misurare ciascun contratto dove esiste. Kafka dichiara ACK senza NAK operativo. MQTT segnala ACK/NAK al gestore locale. La source Redis Streams esegue XACK in modalità consumer group dopo il passaggio al canale del bridge, quindi un errore successivo del runner non è evidenza di redelivery. [Contratti di settlement](../../README.md#source-settlement-capabilities) · [KafkaMessage](../../src/connectors/kafka/kafkamessage.go#L34) · [Redis Streams](../../src/connectors/redis/redissource_stream.go#L209)
- **Effetti esterni.** Una pubblicazione riuscita rimane anche se un passaggio successivo fallisce. Quando si verifica la nuova consegna dopo un errore, far fallire il primo tentativo prima della pubblicazione o osservare esplicitamente eventuali effetti per tentativo. Un conteggio pari a uno in una fixture non dimostra una garanzia exactly-once. [Contratto del workspace](20261202-204240-contratto-di-propagazione-del-filesystem-tra-runner.md)

## Cosa riusare e cosa lasciare ai test di connettore

Condividere solo ciò che è stabile tra almeno due suite, come il build del binario e dei plugin, l'avvio con una configurazione temporanea, la raccolta dei log e la verifica del teardown. Il ricevitore HTTP può servire più scenari con catture per identificativo. Ogni suite dovrebbe avviare solo i servizi necessari. Prima di riusare il driver Compose come base comune, tenere visibili i rilievi sul cleanup con interruzione, sul lint con tag `e2e` e sulla precedenza Git. [Revisione del driver](20261203-115505-verifica-indipendente-della-suite-workspace-e2e-su-docker-compose.md)

Le varianti ES5, JSONata, JSONLogic e WASM, le tabelle di validazione, i casi TLS/JWT e gli errori interni restano in gran parte nei test di package. Ha senso aggiungere un E2E solo quando un confine reale cambia l'esito, per esempio un modulo WASM distribuito come artefatto o un token verificato prima che raggiunga un runner. Per gli agenti usare fixture deterministiche. Per MQTT, Redis, MongoDB, CoAP e Pub/Sub ampliare la matrice quando una pipeline concreta introduce un contratto non coperto, come un topic di destinazione dinamico o una modifica database osservabile. Evitare di replicare la stessa prova per ogni coppia source/runner.

## Assunzioni e confini della valutazione

- **Confidenza alta.** Il binario con plugin reali e un ricevitore osservabile sono già stati usati per la suite del workspace. La fixture NATS locale è già disponibile nei test di package.
- **Confidenza media.** L'ordine proposto privilegia regole di risposta e settlement e riduce i servizi da avviare. Mancano dati su frequenza e criticità delle pipeline in produzione.
- I costi sono relativi alla quantità di infrastruttura. La durata e l'affidabilità delle nuove suite vanno misurate quando esistono. Le suite esistenti sono state inventariate nel repository al commit `4791954`. Questa analisi non introduce nuovi test o gate CI. Signal review: none.
