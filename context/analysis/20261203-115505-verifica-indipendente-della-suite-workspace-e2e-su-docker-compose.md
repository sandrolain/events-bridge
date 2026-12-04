---
kind: analysis
uid: 01a23b8b-2b06-7168-aa09-78a2e0947181
title: Verifica indipendente della suite workspace E2E su Docker Compose
summary: Verifica del task E2E, della copertura della precedenza Git e del teardown dopo interruzione, con esiti su Colima.
categories:
  - research
status: active
created: 2026-12-03T10:55:05Z
updated: 2026-12-03T10:55:44Z
project: events-bridge
links:
  - plan/20261203-095604-integrare-i-test-e2e-del-workspace-con-docker-compose.md

sources:
  - plan/20261203-095604-integrare-i-test-e2e-del-workspace-con-docker-compose.md
---
## Oggetto

Verifica informativa del piano per lo stack E2E su Docker Compose. Il prodotto era al commit `692ff0e`. Il task, il driver, il ricevitore, Compose e le fixture sono stati verificati dal working tree. La revisione ha usato il daemon Colima e le immagini dichiarate dalla suite.

## Funzionamento confermato

- `task test-e2e-workspace` è passato con 10 scenari in circa 33 secondi. Il bootstrap ha avviato Gitea e il ricevitore, creato i repository di prova e caricato il vero binario con plugin Git, HTTP e Docker.
- Il report della suite registra status, byte e numero dei POST, stato dei workspace e nomi dei container. Hanno funzionato Git da payload e metadati, ingresso multipart, sovrascrittura eseguibile, rifiuto del repository escluso, errore e timeout Docker e permanenza di una pubblicazione intermedia dopo errore.
- Ho verificato una seconda volta a livello del daemon la rimozione di container, volume e rete con l'etichetta del progetto Compose del task riuscito.
- `go test -count=1 ./testers/e2e/workspace/receiver`, `task fmt-check`, `task lint` e `git diff --check` sono passati.

## Riscontri

| Priorità | Evidenza | Effetto e correzione |
| --- | --- | --- |
| P1, riprodotto | In `compose_test.go` lo scenario di precedenza registra `events` in `workspace.repositories` e controlla i byte della branch scelta. In un overlay temporaneo, rimuovendo tale registrazione ho ottenuto 500 e zero POST. Il bridge ha tentato la risoluzione legacy prima del runner. Lasciando la registrazione e richiedendo l'assenza di `old.txt` e `remove.txt` della base legacy, il comando Docker ha restituito exit 1 e zero POST. | Lo scenario verde non dimostra l'indipendenza dai metadati legacy. Aggiungere entrambi i casi alla suite e mantenere il successo atteso con i soli file della mappatura selezionata. L'inizializzazione neutra nel bridge deve rispettare quella mappatura. |
| P2, riprodotto | Dopo SIGTERM al binario di test mentre lo stack di prova era in avvio, Docker riportava 2 container, 1 volume e 1 rete per quel progetto. Il teardown esplicito, limitato a quel progetto, ha portato i tre conteggi a zero. | Il teardown automatico copre l'uscita normale e i fallimenti gestiti dal test. L'interruzione controllata richiede un percorso di cleanup dei processi e delle risorse registrate. Il README documenta il ripiego manuale. |
| P2, riprodotto | `golangci-lint run --build-tags=e2e ./testers/e2e/workspace/...` ha riportato 12 segnalazioni, di cui una di complessità e 11 gosec da valutare. Il task standard di lint ha riportato zero. | Il controllo standard non analizza il driver marcato `e2e`. Aggiungere il lint con il tag alla verifica di questa suite e risolvere o motivare le segnalazioni nel contesto delle fixture. |

Il caso positivo da payload usa campi separati e la branch `main`. Il caso da metadati usa `feature`. La matrice del piano prevede anche un caso positivo da payload con URI unica e commit esatto. Lo SHA legacy del caso di precedenza è un dato concorrente.

## Evidenze e limiti

- [Piano e matrice](../plan/20261203-095604-integrare-i-test-e2e-del-workspace-con-docker-compose.md).
- [Scenario di precedenza](../../testers/e2e/workspace/compose_test.go#L235), [configurazione legacy della fixture](../../testers/e2e/workspace/compose_test.go#L497), [teardown Compose del driver](../../testers/e2e/workspace/compose_test.go#L140).
- [Risultati del task](../tmp/workspace-e2e-3147278969/results.json) e [risultati della matrice con overlay](../tmp/workspace-e2e-2718342711/results.json). I report restano dati temporanei della revisione.
- La suite è stata eseguita su Colima. Linux e il gate di consegna completo restano fuori dalle prove eseguite. Le varianti sono state eseguite con un overlay Go. I sorgenti e il piano originale sono rimasti intatti. Signal review: none.
