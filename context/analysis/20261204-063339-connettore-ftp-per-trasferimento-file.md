---
kind: analysis
uid: 01a23f8b-3c53-78a3-879b-7cd86c38360f
title: Connettore FTP per trasferimento file
summary: Valuta compatibilità FTP, FTPS e SFTP per ricevere o consegnare file quando il sistema esterno non supporta POST HTTP multipart.
categories:
  - research
status: draft
created: 2026-12-04T05:33:39Z
updated: 2026-12-04T05:33:39Z
project: events-bridge
links:
  - analysis/20261204-062842-runner-e-source-filesystem-per-pipeline-locali.md

sources:
  - analysis/20261204-062842-runner-e-source-filesystem-per-pipeline-locali.md

---

## Oggetto

Bozza informativa. Valutare un connettore di trasferimento file per integrare produttori o server che richiedono FTP, FTPS o SFTP. Il valore atteso è la compatibilità con sistemi esistenti. La scelta del protocollo dipende dal primo sistema da integrare.

## Stato attuale

La source HTTP può già ricevere un POST multipart, validare i file e allegarli all'evento con SourceFilesProvider. Il bridge li importa nel workspace quando richiesto dai runner. Il codice attuale rappresenta gli allegati in memoria e applica limiti di richiesta e workspace. Questo è il percorso di riferimento per i produttori che supportano HTTP. Un upload ricevuto non costituisce da solo una coda durevole. Il watcher filesystem scelto per la prima integrazione produce metadati su cambiamenti locali.

## Assunzioni

Alta confidenza sulle capacità HTTP, riscontrate nel codice. Bassa confidenza sulla domanda effettiva per FTP, FTPS o SFTP e sulla direzione del trasferimento: non è ancora indicato un sistema esterno concreto. Le opzioni restano proposte e non alimentano un piano di implementazione.

## Opzioni considerate

| Opzione | Caso coperto | Confine | Esito |
| --- | --- | --- | --- |
| Source in ascolto | Un client o apparato deve spedire file al bridge con il proprio protocollo | Emettere un evento solo dopo il completamento del trasferimento e chiarire cosa conferma al client la risposta di successo | proposed |
| Source client con polling | Un partner pubblica file su un server remoto che il bridge deve consultare | Stabilire quando il file è pronto, come riconoscerlo dopo un riavvio e quando considerarlo acquisito. Nessuna cancellazione remota implicita | proposed |
| Runner client | Una pipeline deve consegnare un file a un server esistente | Destinazione configurata, politica esplicita di collisione e pubblicazione via nome temporaneo e rinomina solo se il server offre la semantica richiesta | proposed |

## Criteri per proseguire

- Acquisire un esempio reale con protocollo, direzione, dimensione massima e vincoli del sistema remoto. Distinguere FTP in chiaro, FTPS e SFTP su SSH. Quest'ultimo richiede un protocollo e un'implementazione distinti.
- Per l'ingresso, riutilizzare il contratto degli allegati del workspace quando i limiti in memoria sono adeguati. Valutare staging limitato o lettura a flusso se il caso reale richiede file grandi. Definire le garanzie di ricezione, persistenza e completamento della pipeline prima di promettere retry.
- Valutare librerie mantenute dopo aver individuato protocollo e ruolo. Verificare autenticazione, identità del server quando applicabile, confinamento dei percorsi, limiti e timeout. Un test di integrazione deve osservare i byte trasferiti e coprire trasferimento interrotto, file duplicato e riavvio secondo il contratto scelto.
- Tenere la prima integrazione su un solo ruolo e sul protocollo richiesto dal caso concreto.

## Evidenze

- src/connectors/http/httpsource.go e httpmessage.go: estrazione multipart, limiti e allegati.
- src/message/message.go e src/bridge/bridge.go: contratto SourceFilesProvider e import nel workspace.
- Analisi Runner e source filesystem per pipeline locali: perimetro B e rinvio della inbox persistente.

Signal review: none.
