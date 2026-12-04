---
kind: analysis
uid: 01a23b14-00a2-72a7-808a-0ad2a398e181
title: Verifica indipendente delle correzioni di Luna al workspace condiviso
summary: Verifica delle cinque correzioni, delle pipeline reali su Colima e del conflitto residuo tra workspace neutro e mappatura Git configurata.
categories:
  - research
status: active
created: 2026-12-03T08:44:56Z
updated: 2026-12-03T08:45:41Z
project: events-bridge
links:
  - plan/20261203-085448-correzioni-al-workspace-condiviso-dopo-la-verifica-di-luna.md
  - analysis/20261203-082518-verifica-indipendente-del-workspace-condiviso-implementato-da-luna.md

sources:
  - plan/20261203-085448-correzioni-al-workspace-condiviso-dopo-la-verifica-di-luna.md
  - analysis/20261203-082518-verifica-indipendente-del-workspace-condiviso-implementato-da-luna.md
---
## Oggetto

Verifica informativa delle correzioni di Luna rispetto ai cinque rilievi della revisione precedente. Il binario e i plugin sono stati ricompilati dal working tree sopra `69a07e8`. Il diff di `src/` prima delle prove ha identificatore `1984de26dc35a173c29be5ef4230b15e3bfa437e`. Il [piano correttivo](../plan/20261203-085448-correzioni-al-workspace-condiviso-dopo-la-verifica-di-luna.md) registra la chiusura con alcune prove differite.

## Esito dei cinque rilievi

| Rilievo | Verdetto e prova |
| --- | --- |
| Workspace neutro e mappatura Git | Parzialmente risolto. La pipeline con URI in `git.repository` e commit in `git.commit`, che prima restituiva 500, ha restituito 202 e ha pubblicato i byte previsti. Fallisce ancora il caso con mappatura Git sul payload e metadati legacy presenti. |
| URL canonico del clone | Confermato. Il runner passa `canonical` alla costruzione dell'endpoint. I test verificano host, porta e percorso ricevuti dal transport, mancata chiamata al clone per un repository escluso e rifiuto di un redirect HTTP. |
| Patch ripetibili | Confermato nei casi verificati. Dopo invalidazione la patch e il digest coincidono a workspace invariato. Un file ripristinato scompare dalla patch. Eliminando anche il file aggiunto, il diff torna vuoto. La suite workspace copre il retry dopo il limite di output. |
| Payload scritto da ACP e ADK | Confermato. I test dei due finalizzatori verificano la consegna di byte oltre MaxRead ed entro MaxWrite. Il percorso di lettura degli strumenti conserva il proprio limite. |
| Permessi durante la sovrascrittura Git | Confermato. I test verificano entrambe le transizioni del bit eseguibile. In una pipeline con uno script preesistente non eseguibile, il runner Git lo ha sostituito e Docker lo ha avviato direttamente. Il POST ha ricevuto il contenuto atteso. |

## Difetto residuo

**P1, riprodotto sul binario.** Il requisito concordato affida la scelta del riferimento alla mappatura del runner. Un evento con `repo` valido nel payload JSON e con un altro identificatore in `git.repository` è stato inviato a un runner con `referenceFrom: payload`. La pipeline ha risposto HTTP 500 e non ha effettuato il POST. Il log riportava `workspace repositories are not configured for metadata "git.repository"`. Il risultato atteso era HTTP 202 con pubblicazione dei byte del repository indicato dal payload.

In `ensureWorkspaceMode` la modalità neutra dipende anche da `hasLegacyRepositoryReference`, che tratta come identificatore legacy qualsiasi `git.repository` senza `://`. Il bridge può quindi invocare `resolveWorkspaceSetup` prima che parta il runner Git. La correzione deve fare rispettare la scelta del runner esplicito durante l'inizializzazione, preservando il riuso dei workspace già allegati e coprendo i flussi legacy che richiedono realmente uno snapshot. [Bridge](../../src/bridge/bridge.go#L369).

## Verifiche eseguite

- `go test -count=1 -timeout 120s ./src/message ./src/workspace ./src/bridge ./src/config ./src/connectors/{git,docker,http,acp,adk,es5,jsonata}` passato.
- Race detector su message, workspace e bridge passato. `task fmt-check` e `task lint` passati con zero segnalazioni.
- Build isolato del binario e dei plugin Git, HTTP e Docker tramite `go build` e `go build -buildmode=plugin`. Tutte le pipeline di prova hanno usato il caricamento ordinario dei plugin.
- Su Colima con `alpine:latest` sono passati gli E2E Docker workspace e ACP in modalità locale e container, con agenti fixture. Passate anche le pipeline multipart → Docker → HTTP e riferimento Git → Git → Docker → HTTP con ciascuna mappatura in assenza di metadati concorrenti. Il riferimento Git nelle prove combinate puntava a un repository locale.
- Verificati la permanenza del POST riuscito quando un runner successivo fallisce, il proseguimento dopo un errore gestito dal comando Docker con exit zero e la rimozione del container e del workspace dopo un timeout.
- La suite integrale e `task check` non sono stati ripetuti in questa revisione. Il piano riporta i problemi di gRPC e plugin manager osservati da Luna e le verifiche di gate rimaste sospese.

## Confini

La verifica riguarda le modifiche locali e le fixture descritte. I sorgenti e gli stati del piano correttivo sono rimasti intatti. Signal review: none.
