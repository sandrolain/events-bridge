---
kind: worklog
uid: 01a23a94-207d-7b16-b1cd-00d08e58503e
summary: Implementa il workspace condiviso tra runner Git, Docker e HTTP, con modalità payload ACP/ADK e nuove configurazioni di esempio. Registra i test superati e le verifiche di integrazione e gate rimaste sospese.
context: Esecuzione del piano di implementazione del passaggio dello stato completo tra runner.
agent: codex
created: 2026-12-03T06:25:15Z
updated: 2026-12-03T06:39:39Z
project: events-bridge
links:
  - plan/20261202-215129-workspace-condiviso-tra-runner-con-git-docker-e-http.md

sources:
  - plan/20261202-215129-workspace-condiviso-tra-runner-con-git-docker-e-http.md
---

### Closeout — 2026-12-03 — workspace-condiviso-tra-runner-con-git-docker-e-http

- **Plan ref**: `plan/20261202-215129-workspace-condiviso-tra-runner-con-git-docker-e-http.md` — the entry's identity
- **Task ref** (split only): — (this plan is not split)
- **Outcome** (claims are `expected`: the ledger records the item as
  done, not that it was run — the verdicts below carry the verification):
  - [x] Esporre a source e runner la possibilità di fornire file al tentativo. Il bridge adotta o crea il workspace una sola volta e mantiene un riferimento stabile per i passaggi successivi. — **expected**
  - [x] Separare la richiesta di un workspace neutro dalla risoluzione Git legacy. Conservare la compatibilità dei flussi con riferimento Git implicito e coprire la Git source che emette un commit senza identificatore configurato. — **expected**
  - [x] Implementare l'ingresso HTTP multipart opt-in con lettura limitata dei file, nomi relativi validati e gestione esplicita degli errori. Coprire richieste HTTP già in uso con l'opzione assente. — **expected**
  - [x] Verificare che un secondo runner veda i file scritti dal precedente. Coprire successo, errore, cancellazione prima dell'elaborazione e chiusura del workspace eseguita una sola volta. — **expected**
  - [x] Eseguire i test di message, workspace, bridge e HTTP. — **expected**
  - [x] Aggiornare la vista di payload al passaggio di ogni runner che la usa. Preservare i byte originali e far scadere la segnalazione di scrittura del passaggio precedente. — **expected**
  - [x] Allineare il comportamento di ACP e ADK nelle due modalità di output. La scrittura esplicita aggiorna il payload in entrambe, la risposta testuale è disponibile in `agent.output` e la modalità legacy conserva il fallback testuale. — **expected**
  - [x] Fissare con fixture i default delle configurazioni già in uso e la modalità esplicita adottata dai nuovi esempi. — **expected**
  - [x] Rendere permanente il test agente → JSONata → agente, con una scrittura del primo agente, e aggiungere i casi senza scrittura, payload vuoto e binario e compatibilità legacy. — **expected**
  - [x] Eseguire i test di bridge, workspace, ACP, ADK, ES5 e JSONata. — **expected**
  - [x] Validare la configurazione della mappatura URI o campi di repository e ref, scegliendo in modo deterministico metadati o payload. Documentare la sintassi del riferimento e il comportamento quando il ref è omesso. Usare fixture anche quando i due ingressi contengono valori discordanti. — **expected**
  - [x] Validare il repository canonico rispetto alle regole configurate prima di aprire connessioni e associare credenziali provenienti dalla configurazione. Applicare il vincolo al repository effettivo in presenza di reindirizzamenti o riscritture di trasporto. Registrare errori e provenienza senza esporre segreti. — **expected**
  - [x] Recuperare e risolvere la branch o il commit con il contesto del tentativo. Materializzare il tree del commit, preservando i tipi e i permessi supportati. Tenere eventuali checkout e dati Git temporanei fuori dal workspace montabile e liberarli a fine importazione. — **expected**
  - [x] Unire i file nella directory configurata mantenendo i percorsi estranei all'importazione. Se la sovrascrittura è disattivata, restituire un errore con il percorso in conflitto. Con sovrascrittura ammessa, sostituire i file nei percorsi previsti e gestire le collisioni file-directory come errori espliciti. — **expected**
  - [x] Verificare mappature URI, metadati e payload, repository escluso prima dell'accesso, branch e commit, destinazione, sovrascrittura e collisione. Verificare che una composizione con più snapshot conservi la provenienza e che i flussi legacy con patch mantengano la loro base. — **expected**
  - [x] Eseguire i test di Git, workspace, message e bridge. — **expected**
  - [x] Validare image, comando, contesto Docker, timeout e working directory. Risolvere il contesto configurato o quello attivo e rendere diagnosticabili daemon irraggiungibile e mount indisponibile. — **expected**
  - [x] Eseguire il comando sul bind mount del workspace corrente. Riportare exit code e log limitati separatamente dal payload. Propagare tutte le modifiche, comprese rinomine ed eliminazioni. — **expected**
  - [x] Restituire errore per exit code diverso da zero. In caso di timeout o cancellazione, usare un contesto di cleanup separato e limitato nel tempo per attendere o rimuovere il container prima che il bridge chiuda il workspace. — **expected**
  - [x] Conservare le regole di accesso ai file per i consumatori successivi. Per i workspace con base Git, verificare che una patch generata dopo una mutazione Docker riporti lo stato attuale anziché una copia cached. — **expected**
  - [x] Aggiungere prove su Docker per lettura, scrittura, rinomina e cancellazione, exit code zero dopo errore gestito, exit code non zero, timeout, cancellazione e cleanup. Verificare anche la suite ACP se vengono estratti helper comuni. — **expected**
  - [x] Selezionare un file regolare con le policy del workspace e inviare i byte originali come body. Gestire percorso mancante o negato, file vuoto, file oltre il limite e chiusura della lettura anche in errore. — **expected**
  - [x] Usare destinazione e opzioni HTTP dalla configurazione. Verificare sia il POST in modalità file sia il comportamento HTTP già esistente quando l'opzione manca. — **expected**
  - [x] Considerare errore ogni risposta di pubblicazione fuori da 2xx. Lasciare il file nel workspace per i runner successivi dopo il successo. Conservare lo status della chiamata senza sostituire il payload nella modalità pubblicazione. — **expected**
  - [x] Usare un server HTTP di prova per verificare byte binari esatti, file vuoto, errore di risposta e visibilità dei file dopo il POST. Preparare il caso end-to-end con POST riuscito e fase successiva fallita. — **expected**
  - [x] Eseguire i test HTTP, workspace e bridge. — **expected**
  - [x] Documentare proprietà del workspace, durata, condizione di passaggio, pulizia e persistenza delle pubblicazioni già riuscite. — **expected**
  - [x] Documentare la configurazione di ingresso con file, mappatura e regole Git, bind mount Docker, modalità agente e modalità HTTP file. Usare la sintassi effettiva dei connettori e valori di esempio che non contengano credenziali. — **expected**
  - [x] Fornire esempi verificabili per riferimento Git → Git → Docker → HTTP e upload multipart → Docker → HTTP. Documentare la scelta esplicita della modalità agente nei nuovi esempi e la compatibilità delle configurazioni precedenti. — **expected**
  - [x] Verificare il caricamento dei file di esempio usando il normale parser, la risoluzione dei plugin e il build del progetto. — **expected**
  - [x] Eseguire le suite di package complete indicate in Verification per gli ambiti interessati. Registrare i comandi e l'esito. — **expected**
  - [x] Eseguire `sdt context reindex` e `sdt context lint`. Registrare in Review le evidenze e le celle eventualmente differite con la motivazione. — **expected**
  - [x] I plugin si compilano e si caricano attraverso gli ingressi usuali. Configurazioni ed esempi documentati corrispondono al comportamento verificato. — **expected**
  - **open**: 5 item(s) not done in the ledger — see the plan
- **Remaining scope**:
  - O1 Una source può fornire payload, un filesystem o un riferimento. Un runner può allegare i file preparati e il runner seguente li riceve.
  - O2 Il runner Git legge una stringa URI oppure un riferimento in campi separati nei metadati o nel payload, secondo la mappatura configurata. Applica le regole configurate prima di accedere al repository. Un riferimento consentito a un commit o a una branch produce uno snapshot con commit identificabile. Il runner unisce i file dello snapshot nella directory configurata e rispetta la regola di sovrascrittura. Se la configurazione vieta una sovrascrittura, una collisione interrompe l'evento e l'errore indica il percorso in conflitto. Un repository escluso dalle regole interrompe l'elaborazione come errore del runner.
  - O3 Un comando Docker legge e modifica il filesystem montato. Dopo il successo, il runner successivo osserva aggiunte, modifiche, rinomine ed eliminazioni sull'intero albero.
  - O4 Nella sequenza agente → JSONata → agente, il secondo agente legge il payload aggiornato da JSONata. Una scrittura dell'agente precedente non lo sovrascrive. I dati originali restano leggibili. In una nuova pipeline la risposta testuale senza scrittura esplicita compare in agent.output e lascia invariato il payload. Una configurazione esistente mantiene il comportamento precedente.
  - O5 Le prove end-to-end coprono un evento con riferimento Git e una source con file, seguiti da Docker e da un runner che verifica il contenuto risultante. Un container con exit code diverso da zero interrompe l'evento e il bridge rilascia il workspace. Un container che gestisce un fallimento previsto e termina con zero consegna lo stato risultante al runner successivo.
  - O6 Un runner HTTP intermedio può inviare i byte di un file del workspace a una destinazione configurata e i passaggi successivi possono ancora usare il file. A fine tentativo il bridge elimina la copia locale. Se un passaggio successivo fallisce, una pubblicazione già riuscita rimane alla destinazione.
- **Files affected**: README.md; go.mod; src/message; src/workspace; src/bridge; src/connectors/{git,docker,http,acp,adk}; src/config/config_test.go; testers/config/{git-docker-http.yaml,http-multipart-docker-http.yaml}
- **Acceptance**: pending: l implementazione è completa; l accettazione del comportamento end-to-end attende il rerun delle celle c32-c34 e la chiusura dei criteri c36-c37 e c39.
- **Decisions**: Mantenute configurazioni ACP/ADK esistenti in modalità legacy; i nuovi esempi selezionano outputMode esplicito.
- **Lessons / Do-Not-Repeat candidates**: none; nessun segnale riutilizzabile verificato.
- **Signal review**: none
- **Deviations / blockers**: Docker E2E saltato per assenza locale di alpine:3.23; le pipeline combinate non eseguite. Il full suite ha timeout nei package gRPC e plugin. task check non avviato integralmente per evitare report in root; Trivy senza rete e hadolint/go-licenses con findings/configurazioni esistenti.
- **Review verdicts**:
  Le evidenze di esecuzione e gli esiti dei gate vengono registrati durante la consegna.
- **Gate**: 2026-12-03T06:15:33Z (sdt agent gate) — excluded
- **Provenance**: `plan/20261202-215129-workspace-condiviso-tra-runner-con-git-docker-e-http.md` (checklist, `## Review`), generated by `sdt context close` on 2026-12-03
#### Update — 2026-12-03

updated 2026-12-03T06:39:30Z

- Commit: `69a07e83cd4281feb81d1a97a14fc44563ff98c4` (`feat(workspace): share files across runners`).
