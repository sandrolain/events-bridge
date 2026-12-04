---
kind: analysis
uid: 01a23847-d264-714f-bb76-53e510ae4340
title: Contratto di propagazione del filesystem tra runner
summary: Decisione di propagare l’intero stato del messaggio tra runner e riscontri su sorgenti, Git, bind mount Docker e coerenza del payload.
context: Requisiti raccolti in chat e decisione sulla propagazione dell’intero filesystem
objective: pipeline-filesystem-handoff
categories:
  - new-feature
  - bug
status: active
created: 2026-12-02T19:42:40Z
updated: 2026-12-02T20:46:19Z
project: events-bridge
links:
  - analysis/20261202-201957-verifica-del-supporto-a-eventi-e-filesystem-virtuali.md
  - analysis/20261202-203419-prototipo-filesystem-apis-e-bind-mount-docker.md
  - analysis/20261201-061953-workspace-propagation-and-agent-integration.md

sources:
  - analysis/20261202-201957-verifica-del-supporto-a-eventi-e-filesystem-virtuali.md
  - analysis/20261202-203419-prototipo-filesystem-apis-e-bind-mount-docker.md
  - analysis/20261201-061953-workspace-propagation-and-agent-integration.md
plans_ids:
  - 01a23886-d439-72b4-805a-694fe4ccfcdc
---
## Problema

Events Bridge deve poter elaborare nella stessa pipeline eventi con payload, alberi di file e riferimenti a contenuti da recuperare. L'esito atteso è un'implementazione da pianificare a partire da questa analisi. Il risultato di questo lavoro è il contratto di comportamento con le evidenze e le decisioni già espresse.

## Stato attuale

| Area | Riscontro |
| --- | --- |
| Messaggio in main | Il bridge conserva il payload e può creare un workspace temporaneo. RunnerInput espone GetWorkspace. Un runner può operare sul workspace ricevuto, ma il contratto ordinario non gli consente di allegarne uno nuovo. |
| Git in main | La source emette un evento con dati sui commit e metadati Git. Il bridge risolve un identificatore di repository locale configurato e un hash completo. Un riferimento composto dal solo nome di branch resta fuori dalla risoluzione a valle. L'omissione di repositoryId nella source produce un riferimento parziale quando viene emesso git.commit. |
| Agenti e trasformazioni in main | ACP e ADK usano il workspace e possono scrivere il payload. ES5 e JSONata/gnata elaborano il payload del messaggio. Con agente → JSONata → agente, il workspace può esporre il payload precedente e il flag della prima scrittura può far sovrascrivere quello aggiornato. |
| Branch filesystem-apis | GetFilesystem e SetFilesystem consentivano la propagazione di un filesystem. La source Git allegava la working tree in sola lettura. Il runner Docker copiava i file su disco, li montava in /workspace ed eseguiva il comando. Reimportava soltanto i percorsi selezionati, sotto /artifacts, come stream TAR. |
| Docker in main | ACP usa un container con accesso ai file mediato da MCP. Il runner Docker generico con bind mount appartiene al prototipo. |

## Assunzioni

- **Confidenza alta.** Il passaggio dei file riguarda i runner della stessa elaborazione. La risposta in chat precisa che ogni runner successivo deve ricevere quanto preparato o lasciato dai precedenti.
- **Confidenza alta.** Il bind mount richiesto riguarda un runner Docker generico. Il comportamento già definito per gli agenti ACP e ADK resta quello mediato dai loro strumenti.

## Decisioni di comportamento

- **Utente, 2026-12-02.** «il runner successivo deve ricevere quando preparato o lasciato da quelli precedenti». Dopo ogni passaggio riuscito, il messaggio porta avanti il payload corrente, i metadati e l'intero albero di lavoro. Se Docker aggiunge build/app, rinomina input.txt in source.txt ed elimina tmp.txt, il runner successivo vede build/app e source.txt. tmp.txt risulta assente.
- **Utente, 2026-12-02.** Il runner Docker monta il filesystem dell'evento in un container e vi esegue l'elaborazione. Un runner successivo può usare i file risultanti senza dichiararli singolarmente.
- **Utente, 2026-12-02.** Ogni passaggio eseguito deve riuscire perché l'evento prosegua. Un errore del runner, incluso un exit code Docker diverso da zero, interrompe la pipeline per quell'evento e il bridge scarta il workspace del tentativo. Se un fallimento è previsto e l'evento deve proseguire, il comando nel container lo gestisce e termina con exit code zero dopo avere preparato lo stato da consegnare. Per esempio, un controllo che trova un problema previsto può scrivere report.json e uscire con zero. Se il comando esce con un codice diverso da zero, i runner successivi non ricevono quel report né il resto dello stato parziale.
- **Utente, 2026-12-02.** L'evento porta l'URI del repository Git come stringa unica oppure il riferimento in campi separati nei metadati o nel payload. Il runner Git configura una o più regole per validare i repository ammessi. Per esempio, un evento può portare una stringa URI nel payload oppure campi separati per repository e ref. Il runner valuta il repository rispetto alle regole configurate prima di accedervi.
- **Utente, 2026-12-02.** Qualunque runner, anche intermedio, può inviare file dello stato corrente a una destinazione esplicita, per esempio tramite un commit Git o un POST HTTP. Anche i runner Docker possono consumare ed elaborare dinamicamente i file durante la catena. Al termine del tentativo il bridge elimina i file locali del workspace. Per esempio, un runner HTTP può inviare un report e il runner successivo può ancora leggerlo prima della pulizia finale.
- **Utente, 2026-12-02.** Una pubblicazione riuscita rimane valida se un runner successivo fallisce. In quel caso il bridge interrompe l'evento e pulisce il workspace locale. Un POST già completato o un commit già pubblicato resta alla destinazione, senza rollback o compensazione da parte del bridge.
- **Utente, 2026-12-02.** Il runner Git unisce i file recuperati al filesystem corrente del messaggio. La configurazione del runner determina la directory di destinazione nel workspace e se i file già presenti possono essere sovrascritti. Per esempio, con destinazione repos/progetto il runner aggiunge lì i file del repo. I file precedenti in altre directory restano disponibili. Se un file è già presente e la sovrascrittura è disabilitata, il runner segnala il percorso in conflitto e restituisce un errore che interrompe l'elaborazione dell'evento.
- **Utente, 2026-12-02.** La prima versione include la pubblicazione HTTP di file del workspace. Per esempio, un runner intermedio invia i byte di build/app in un POST alla destinazione configurata. La pubblicazione Git resta fuori dalla prima versione.
- **Utente, 2026-12-02.** Per ciascuna pipeline, la configurazione del runner Git indica dove leggere la URI o i campi del riferimento. Se payload e metadati propongono valori diversi, conta la mappatura configurata. Per esempio, se la configurazione seleziona i metadati, il valore Git nel payload non influisce sulla scelta del repository.
- **Utente, 2026-12-02.** Nelle nuove pipeline il payload cambia solo quando ACP o ADK lo scrive esplicitamente. La risposta testuale è disponibile in agent.output. Le pipeline esistenti conservano la risposta testuale come payload quando l'agente non scrive esplicitamente. Per esempio, un agente che risponde «Build verificata» senza scrivere il payload lascia invariati i dati della nuova pipeline e registra il testo in agent.output.
- **Requisiti raccolti in chat.** La source può emettere un evento con dati, fornire i file direttamente o indicare un riferimento Git. Un runner può recuperare o costruire il filesystem. Gli agenti e Docker possono elaborare i file. ES5 e JSONata possono trasformare il payload.

```mermaid
flowchart LR
    S["Source<br/>Payload, file o riferimento"] --> G["Runner Git, se necessario<br/>Prepara i file dal riferimento"]
    G --> D["Runner Docker<br/>Monta e modifica i file"]
    D --> R["Runner successivo<br/>Riceve payload, metadati e intero albero risultante"]
```

## Options considered

### Option A — Propagare l'intero albero di lavoro

Le modifiche riuscite, comprese rinomine ed eliminazioni, sono visibili ai runner successivi. La regola vale anche quando un passaggio produce più file senza conoscerne in anticipo i nomi. Richiede che il ciclo di vita dei file copra il tentativo e che il mount possa essere rilasciato prima della pulizia.

- **Outcome:** accepted (user, 2026-12-02).

### Option B — Propagare soltanto gli artefatti dichiarati

Il runner consegna esclusivamente gli output nominati nella sua configurazione. Il prototipo ha verificato questo modello e rendeva prevedibile l'elenco dei file in uscita. Una rinomina o eliminazione arbitraria dentro il mount non si riflette nell'albero del messaggio.

- **Outcome:** rejected (la selezione dei soli artefatti non soddisfa la decisione dell'utente di propagare l'intero albero).

## Raccomandazioni per il piano

- Riusare il workspace per tentativo già gestito dal bridge, l'API di mount provata dal prototipo e l'ordinamento dei runner in main. Conservare il controllo del bridge su cancellazione, settlement e pulizia.
- Per Git, risolvere la branch una volta e fissare il commit usato per il tentativo. Valutare la compatibilità con git.repository e git.commit durante la definizione della mappatura dei riferimenti. La working tree del prototipo non identifica necessariamente il commit rilevato dalla source.
- Usare il payload corrente come valore di riferimento tra runner. Conservare i byte originali leggibili dagli agenti. Applicare una scrittura dell'agente al passaggio che la effettua. Tenere exit code e log Docker separati dal payload.

## Objectives

- [ ] O1 Una source può fornire payload, un filesystem o un riferimento. Un runner può allegare i file preparati e il runner seguente li riceve. <!-- c1 -->
- [ ] O2 Il runner Git legge una stringa URI oppure un riferimento in campi separati nei metadati o nel payload, secondo la mappatura configurata. Applica le regole configurate prima di accedere al repository. Un riferimento consentito a un commit o a una branch produce uno snapshot con commit identificabile. Il runner unisce i file dello snapshot nella directory configurata e rispetta la regola di sovrascrittura. Se la configurazione vieta una sovrascrittura, una collisione interrompe l'evento e l'errore indica il percorso in conflitto. Un repository escluso dalle regole interrompe l'elaborazione come errore del runner. <!-- c2 -->
- [ ] O3 Un comando Docker legge e modifica il filesystem montato. Dopo il successo, il runner successivo osserva aggiunte, modifiche, rinomine ed eliminazioni sull'intero albero. <!-- c3 -->
- [ ] O4 Nella sequenza agente → JSONata → agente, il secondo agente legge il payload aggiornato da JSONata. Una scrittura dell'agente precedente non lo sovrascrive. I dati originali restano leggibili. In una nuova pipeline la risposta testuale senza scrittura esplicita compare in agent.output e lascia invariato il payload. Una configurazione esistente mantiene il comportamento precedente. <!-- c4 -->
- [ ] O5 Le prove end-to-end coprono un evento con riferimento Git e una source con file, seguiti da Docker e da un runner che verifica il contenuto risultante. Un container con exit code diverso da zero interrompe l'evento e il bridge rilascia il workspace. Un container che gestisce un fallimento previsto e termina con zero consegna lo stato risultante al runner successivo. <!-- c5 -->
- [ ] O6 Un runner HTTP intermedio può inviare i byte di un file del workspace a una destinazione configurata e i passaggi successivi possono ancora usare il file. A fine tentativo il bridge elimina la copia locale. Se un passaggio successivo fallisce, una pubblicazione già riuscita rimane alla destinazione. <!-- c6 -->

## Confini

L'analisi riguarda una pipeline nello stesso processo Events Bridge, inclusa l'esecuzione di un runner in container. La pubblicazione esplicita è responsabilità dei runner. La pubblicazione Git nella prima versione, la conservazione automatica da parte del bridge, il trasferimento tra istanze, le modifiche a retry e concorrenza e la scelta di dipendenze restano fuori da questa analisi.

## Evidenze e fonti

- [Verifica di main](20261202-201957-verifica-del-supporto-a-eventi-e-filesystem-virtuali.md). La prova sul riuso del workspace ha riprodotto il payload obsoleto. Gli E2E ACP con fixture hanno verificato l'accesso via MCP.
- [Verifica di filesystem-apis](20261202-203419-prototipo-filesystem-apis-e-bind-mount-docker.md). Su Colima, la prova con un file montato ha verificato esecuzione e raccolta selettiva. La pipeline storica HTTP → build → HTTP è stata esaminata nel codice. Il prototipo è al commit bad9f55.
- [Analisi precedente su workspace e agenti](20261201-061953-workspace-propagation-and-agent-integration.md). Documenta il ciclo di vita per tentativo, il confine di settlement e i limiti della copia dal prototipo.
- [Gestione degli errori del bridge](../../src/bridge/bridge.go) e [chiusura del workspace](../../src/message/message.go). Il riferimento locale main esaminato è al commit b026c6f.
