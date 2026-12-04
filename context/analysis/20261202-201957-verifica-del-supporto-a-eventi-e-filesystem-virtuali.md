---
kind: analysis
uid: 01a23833-04e3-7451-80e2-479c275bbe72
title: Verifica del supporto a eventi e filesystem virtuali
summary: Verifica dei cinque requisiti su source, riferimenti Git e runner. Esito parziale con una regressione nella composizione dei runner.
context: Revisione informativa richiesta dei flussi source, workspace e runner
categories:
  - research
status: active
created: 2026-12-02T19:19:57Z
updated: 2026-12-02T19:24:15Z
project: events-bridge
links:
  - plan/20261201-220049-implement-source-agnostic-payload-workspaces-for-file-based-runners.md

sources:
  - plan/20261201-220049-implement-source-agnostic-payload-workspaces-for-file-based-runners.md
---
## Problema

Verificare il supporto effettivo a eventi con payload, riferimenti a filesystem e gestione dei file da parte dei runner. Esito atteso informativo. Interpreto «venti» come «eventi» e «gnata» come il runner JSONata, che usa la libreria gnata.

## Riscontro sui requisiti

1. Il contratto SourceMessage espone identificatore, metadata e byte. Source.Produce restituisce RunnerMessage, quindi una source Go può allegare un Workspace con SetWorkspace. La source Git inclusa emette JSON con informazioni sui commit e percorsi dei file, più il riferimento Git nei metadata. I file vengono materializzati nel bridge quando un runner richiede il workspace. Riferimenti: src/message/message.go:12, src/message/message.go:131, src/connectors/source.go:10, src/connectors/git/gitsource.go:317 e :399.
2. Una source non Git può fornire gli stessi metadata. I valori predefiniti sono git.repository e git.commit, entrambi configurabili. Il repository è un identificatore con percorso locale configurato e il commit richiede l'hash completo. La branch è configurabile nella source Git per il polling e viene rappresentata a valle tramite il commit osservato. Una branch come riferimento da risolvere a valle e un riferimento presente solo nel body JSON non sono gestiti automaticamente. La source Git emette il commit anche con repositoryId assente. In quel caso il primo runner con workspace fallisce per metadata parziali. Riferimenti: src/bridge/bridge.go:335, src/workspace/snapshot.go:24, src/connectors/git/gitmessage.go:25 e src/connectors/git/gitsource.go:25.
3. Il bridge risolve e materializza uno snapshot locale su richiesta di ACP o ADK. Il runner riceve GetWorkspace e può leggere e creare file al suo interno, ma RunnerInput non espone l'assegnazione di un nuovo workspace. Il clone e il fetch sono presenti nella source Git. Non esiste un runner incluso che clonando un repo remoto produca un evento filesystem riutilizzabile. Riferimenti: src/bridge/bridge.go:302, src/bridge/bridge.go:422, src/message/message.go:44 e src/connectors/git/gitsource.go:256.
4. I runner agente espongono i byte originali in sola lettura, il payload modificabile e i file del workspace. ACP e ADK restituiscono le scritture sul payload al messaggio e, con una base Git, le modifiche ai file come patch nei metadata. Senza snapshot il workspace resta disponibile durante la lavorazione e viene chiuso al settlement. Riferimenti: src/connectors/acp/acprunner.go:260, src/connectors/adk/adkrunner.go:166 e src/message/message.go:192.
5. ACP in modalità Docker usa MCP per l'accesso ai file e al payload. ADK usa tool propri. JS riceve RunnerInput e JSONata/gnata usa il payload per produrre il nuovo JSON. L'integrazione con Docker disponibile è quella del runner ACP. Riferimenti: README.md:323, src/connectors/es5/es5runner.go:232 e src/connectors/jsonata/jsonatarunner.go:201.

## Problema di composizione riprodotto

Nella sequenza agente → trasformazione del payload → agente il bridge riusa il workspace senza riallineare il payload con RunnerMessage.GetData. La copia del workspace è inizializzata quando il workspace viene creato e il flag PayloadModified rimane impostato dopo una scrittura. La prova tramite overlay Go ha restituito 'second agent reads "first agent", workspace marks it modified = true'. I finalizzatori ACP e ADK possono quindi ripristinare il payload scritto dal primo agente, sovrascrivendo la trasformazione intermedia. Anche se il primo agente restituisce il testo senza scrivere il payload, la copia del workspace resta quella che precedeva il suo aggiornamento del messaggio. Riferimenti: src/bridge/bridge.go:335 e :374, src/workspace/workspace.go:149 e :230, src/connectors/acp/acprunner.go:260 e src/connectors/adk/adkrunner.go:166.

## Confini della revisione

Sono stati verificati i contratti esposti e i connettori inclusi. Nessun cambiamento al codice. La verifica riguarda l'esecuzione di una pipeline locale e il Docker di ACP con fixture. Non è previsto l'uso di un modello remoto.
## Verifica eseguita

- Passati i test dei package bridge, message, workspace e dei connettori Git, ACP, ADK, ES5, JSONata e plugin. ADK e plugin hanno richiesto l'accesso a porte o socket locali, e il package plugin è passato alla ripetizione isolata.
- Passati i due E2E ACP via go test -count=1 -tags integration -timeout 4m -v -run '^TestACP(Container|LocalProcess)MCPWorkspaceEndToEnd$' ./src/connectors/acp con EVENTS_BRIDGE_DOCKER_E2E=1. La fixture locale include un evento con solo payload. Nessuna chiamata a un modello AI reale.
- La prova mirata del riuso del workspace ha fallito come riportato sopra. Il test era temporaneo e non è entrato nel sorgente.
- Signal review: none.
