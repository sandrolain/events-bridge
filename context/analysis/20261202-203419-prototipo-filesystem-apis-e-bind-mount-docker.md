---
kind: analysis
uid: 01a23840-2b1a-7a18-9eca-2f60258d1e19
title: Prototipo filesystem-apis e bind mount Docker
summary: Verifica del runner Docker storico, del montaggio della copia del filesystem del messaggio e del ritorno selettivo degli artefatti.
context: Chiarimento del requisito Docker e confronto con main
categories:
  - research
status: active
created: 2026-12-02T19:34:19Z
updated: 2026-12-02T19:35:27Z
project: events-bridge
links:
  - analysis/20261202-201957-verifica-del-supporto-a-eventi-e-filesystem-virtuali.md

sources:
  - analysis/20261202-201957-verifica-del-supporto-a-eventi-e-filesystem-virtuali.md
---
## Obiettivo

Verifica informativa del prototipo sul branch filesystem-apis, commit bad9f55036e6cb11fd5dd007fdc8534f0a192d47. Il requisito chiarito consiste nell'eseguire un comando in un container con il filesystem del messaggio disponibile come mount Docker.

## Prova storica

RunnerMessage offre GetFilesystem e SetFilesystem. Il filesystem può arrivare dalla source o essere sostituito da un runner. La source Git allega un adattatore in sola lettura della working tree disponibile. La risoluzione del riferimento Git guida l'evento ma il filesystem allegato è la working tree, senza materializzazione dal tree del commit osservato. Riferimenti nel branch in src/message/message.go:136, src/connectors/git/gitsource.go:353 e src/connectors/git/gitmessage.go:38.

DockerRunner copia il filesystem in una directory temporanea locale e chiede a Docker di montarla come bind mount, per impostazione predefinita scrivibile in /workspace. Avvia il comando configurato nel container e aspetta la terminazione. Se abilitata, la cattura mette il flusso dei log nel payload. Al termine sono raccolti i percorsi configurati in artifacts e salvati sotto /artifacts nel filesystem del messaggio se questo accetta scritture. Le altre modifiche alla directory montata vengono rimosse con la directory temporanea. Riferimenti nel branch in src/connectors/docker/dockerrunner.go:148, :254, :350 e :427.

La configurazione manuale più recente in testers/config/http-docker-golang-http.yaml invia in multipart il progetto Go di esempio, estrae l'archivio in /workspace ed esegue go test e go build nel container. Dichiara /workspace/app come artefatto. Il runner HTTP seguente invia il payload e quindi non legge /artifacts/app.gz. DockerRunner conserva il flusso tar di CopyFromContainer, eventualmente compresso, senza estrarre il singolo file. Il test di raccolta originale controlla l'esistenza del percorso, senza verificare il contenuto. Riferimenti nel branch nel file YAML alle righe 24 e 45, in src/connectors/http/httprunner.go:80 e in src/connectors/docker/dockerrunner_test.go:526.

## Confronto con main

Main espone il workspace al container ACP tramite MCP. Il connettore generico Docker del prototipo è assente. Il bind mount con esecuzione di un comando del branch storico corrisponde al requisito chiarito. L'importazione automatica dell'intero filesystem modificato e la consegna HTTP del binario richiederebbero un comportamento ulteriore.

## Limiti della verifica

La configurazione manuale upload → build → HTTP è stata confrontata con il codice. Il test di integrazione del runner verifica in isolamento la lettura di un file montato. Nessuna modifica alle sorgenti del branch o di main.

## Verifica eseguita

Con Go 1.25.5 sono passati i test brevi di fsutil, message, Git, Docker e format. Su Docker Colima sono passati i test storici di lettura dal mount e di raccolta degli artefatti. Una prova temporanea aggiuntiva ha trasformato input.txt in result.txt dentro il mount, verificato che il contenuto restituito sotto /artifacts/result.txt fosse un TAR contenente il file trasformato e verificato che un secondo file non dichiarato restasse fuori dal messaggio. Signal review: none.
