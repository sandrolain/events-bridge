---
kind: analysis
uid: 01a23f86-b41d-7276-9044-dfb27a8f1fc7
title: Runner e source filesystem per pipeline locali
summary: Confronta il prototipo filesystem-apis con la pubblicazione persistente e valuta un watcher locale e una inbox di file.
categories:
  - research
status: active
created: 2026-12-04T05:28:42Z
updated: 2026-12-04T05:42:02Z
project: events-bridge
links:
  - analysis/20261204-062304-pubblicazione-atomica-di-directory-come-connettore-ufficiale.md
  - analysis/20261202-203419-prototipo-filesystem-apis-e-bind-mount-docker.md

sources:
  - analysis/20261204-062304-pubblicazione-atomica-di-directory-come-connettore-ufficiale.md
  - analysis/20261202-203419-prototipo-filesystem-apis-e-bind-mount-docker.md
plans_ids:
  - 01a23f93-48de-79d2-ba29-48a1a133d000
---

## Oggetto

Analisi informativa. Estende la valutazione del publisher con usi ulteriori, un confronto con il prototipo e una proposta per una sorgente filesystem.

## Ramo storico

I riferimenti locali filesystem-apis e origin/filesystem-apis puntano entrambi a bad9f55036e6cb11fd5dd007fdc8534f0a192d47. Verifica tramite git ls-tree, git log, git grep e lettura dei file a quel commit. Non risultano un runner di pubblicazione su volume persistente o una source per notifiche filesystem. Docker raccoglieva artefatti selezionati nel filesystem del messaggio; format trasformava dati, metadati e file del messaggio. fsutil implementava le astrazioni filesystem, inclusi OSFS e MemMapFS; Git esponeva una vista in sola lettura. Sono precedenti utili per selezione e composizione, senza equivalenza con una release atomica esterna. Il ramo non è stato eseguito.

## Runner

| Operazione | Caso d'uso | Priorità proposta |
| --- | --- | --- |
| Pubblicare un albero completo | Siti, documentazione, report con risorse, export multifile | Prima versione, attivazione con sostituzione atomica di current |
| Scrivere un file atomico | JSON per un altro servizio, report singolo, scambio via cartelle condivise | Seconda operazione candidata. Sorgente dal workspace o payload, file temporaneo accanto alla destinazione, politica esplicita per i conflitti |
| Importare un file o albero nel workspace | Template, asset comuni o dati di riferimento in pipeline iniziate da HTTP o broker | Estensione di sola lettura, con sorgente fissata in configurazione e limiti. Diversa dalla source che avvia la pipeline |
| Inventario e digest degli output | Audit, verifiche e identificazione dei duplicati | Metadati opzionali quando un consumatore ne ha bisogno. I digest non costituiscono da soli una politica di idempotenza |

Nella prima versione non estendere il runner a sincronizzazione distruttiva, pulizia o retention, append concorrente, archivio o trasformazioni. Valutare packaging e trasformazioni come passi autonomi. Il publisher usa confini di lettura del workspace, scrittura confinata a radici configurate e limiti. L'atomicità del file richiede una decisione sulla sovrascrittura che regga anche con più scrittori; non basta un controllo di esistenza prima della rinomina.

## Source

| Modalità | Caso d'uso | Contratto |
| --- | --- | --- |
| Watcher di cambiamenti | Invalidare cache, notificare un nuovo export, attivare una rigenerazione | Una radice locale configurata e filtri. Evento con tipo e percorso relativo. Possibili perdita e duplicati. Segnalare overflow e definire una riconciliazione se conta lo stato finale |
| Inbox di file pronti | Import CSV, scansioni, report da programmi legacy | Protocollo con produttore: scrivere fuori dalla vista del watcher e rinominare nello stesso filesystem, o usare un marcatore di completamento. Scansione iniziale e periodica per file rimasti, allegato limitato e isolato. Se il flusso richiede retry o ripresa, aggiungere stato persistente e lifecycle separato |

Partire da watcher locale non ricorsivo e soli metadati, con filtri e cancellazione pulita. Per inbox con contenuto riusare SourceFilesProvider e l'import già presente per HTTP multipart; la sua rappresentazione in memoria richiede limiti. Smorzare eventi ravvicinati riduce i duplicati ma non certifica che un file abbia finito di essere scritto. Separare radice osservata e destinazione del runner per evitare loop. Il modulo fsnotify è già indiretto in go.mod. Il codice locale della v1.10.1 documenta overflow, monitoraggio della directory padre, assenza di ricorsione nell'API pubblica e limiti sui filesystem di rete. La scelta dello strumento resta per una futura implementazione.

## Assunzioni e verifica

Alta confidenza per la verifica dei riferimenti locali e delle API del workspace. Media per l'utilità generale, inferita dai casi d'uso. Il fallback per la documentazione fsnotify è il sorgente installato, in particolare fsnotify.go e README.md. captured: https://pkg.go.dev/github.com/fsnotify/fsnotify@v1.10.1 — crawldown failed: risoluzione DNS di pkg.go.dev.

Per una futura implementazione verificare cambiamenti prodotti da rinomina, filtro sui temporanei, overflow, chiusura del watcher e assenza di feedback. Per inbox verificare file già presenti all'avvio, duplicati e acquisizione di file completi. Per il runner verificare confinamento, limiti, conflitti, errore durante la copia e versione osservata dal consumatore.

## Proposta

Scelta B, accettata dall’utente il 2026-12-04. La prima integrazione ufficiale comprende il runner che pubblica atomicamente directory dal workspace e la source watcher locale non ricorsiva, con filtri ed eventi di soli metadati. Il deploy della demo continua a usare la sorgente Git.

Scelta A per il watcher, accettata dall’utente il 2026-12-04. Segnalare le notifiche perse e continuare a osservare senza scansione di recupero. Durante un picco, aggregare i cambiamenti e applicare un limite alla frequenza di emissione. L’aggregazione è intenzionale e distinta dalla perdita di notifiche: se il backend perde eventi o il limite di percorsi aggregabili viene superato, la pipeline riceve un segnale esplicito che i dettagli sono incompleti.

Per i produttori che possono inviare file, riusare POST HTTP multipart. La inbox con retry persistente è fuori dal perimetro scelto. La bozza FTP tratta i produttori che richiedono un protocollo diverso.

## Objectives

- [ ] O1 Pubblicare una directory del workspace come release completa e attivarla atomicamente. <!-- c1 -->
- [ ] O2 Osservare una directory locale con filtri, aggregazione, frequenza limitata e segnalazione della perdita. <!-- c2 -->
- [ ] O3 Usare il runner ufficiale nell’esempio Git → Docker → Caddy e confinare il packaging della demo all’esempio. <!-- c3 -->

Signal review: none.
