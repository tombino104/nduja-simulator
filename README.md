# 'Nduja Simulator 🌶️

Gioco 3D nel browser (Three.js) con modalità storia, dungeon, infinita e **Arena PvP multiplayer**.
Questa repo contiene il gioco e il piccolo server che lo ospita: file statici, relay WebSocket per l'arena
e classifica Elo su SQLite.

```
public/            il gioco (index.html), Three.js e font in locale, adattatore di rete (net-shim.js)
server/server.js   HTTP + WebSocket + SQLite (unica dipendenza: ws)
tests/             test del server (npm test)
Dockerfile         immagine amd64/arm64 (pubblicata su ghcr.io dalla CI a ogni push su main)
```

## Avvio

```bash
npm ci
npm start                    # http://localhost:3000
# oppure
docker compose up --build
```

Serve Node 22.13 o più recente (usa `node:sqlite`, nessun modulo nativo da compilare).

## Telefono e tablet

Se il puntatore principale è un dito, il gioco chiede di girare il telefono in orizzontale e mostra i comandi
touch: a sinistra la leva per muoversi (spinta oltre il cerchio si corre), a destra si trascina per guardare,
più i tasti per colpire, saltare, usare, abbassarsi, cambiare arma, kit, raffica, chat e pausa.
Su Android passa anche a schermo intero; Safari su iPhone non lo permette.
Per provarli sul computer aggiungi `?touch=1` all'indirizzo (`?touch=0` li disattiva).

## Come funziona il multiplayer

Il gioco è *peer-authoritative*: ogni client invia il proprio stato (posizione, arma, vita, colpi sparati,
chat) circa 15 volte al secondo e calcola da solo i danni che subisce. Il server non simula nulla:

- tiene le stanze (il codice partita scelto nella lobby, max 12 giocatori ciascuna),
- raccoglie l'ultimo stato di ogni giocatore e lo ridistribuisce agli altri a 15 Hz,
- salva la classifica Elo (`/api/ratings`).

`public/net-shim.js` espone al gioco le stesse chiamate che offre Claude agli artifact
(`window.claude.use('room' | 'db' | 'user')`) appoggiandole al server. Se la pagina gira dentro Claude,
l'adattatore non si installa e il gioco usa le funzioni native: lo stesso `index.html` funziona in entrambi i posti.

**Limiti noti:** chi apre la console del browser può barare (i danni sono decisi dai client). Il server
limita solo ciò che può: stanze piene, dimensioni e frequenza dei messaggi, e aggiornamenti Elo implausibili
(al massimo ±33 punti e una partita alla volta). Va bene tra amici; per giocare con sconosciuti servirebbe
la validazione dei colpi lato server.

## Configurazione (variabili d'ambiente)

| Variabile | Default | Significato |
| --- | --- | --- |
| `PORT` | `3000` | porta HTTP/WebSocket |
| `DATA_DIR` | `./data` (`/data` nel container) | dove sta `nduja.sqlite` |
| `MAX_PLAYERS` | `12` | giocatori per stanza |
| `MAX_ROOMS` | `200` | stanze contemporanee |
| `MAX_CONNECTIONS` | `300` | connessioni WebSocket totali |
| `ALLOWED_ORIGINS` | vuoto (tutte) | elenco di origin ammesse per il WebSocket, separate da virgola, es. `https://nduja.serverlore.net` |

## Pubblicazione

Ogni push su `main` fa partire la CI (`.github/workflows/ci.yml`): test, poi build multi-architettura e push su
`ghcr.io/tombino104/nduja-simulator:latest`. Un tag `vX.Y.Z` pubblica anche `:X.Y.Z`. Il pacchetto su GHCR deve essere **pubblico** perché
Umbrel possa scaricarlo senza credenziali.
L'app per Umbrel sta nello store [tombino104-store](https://github.com/tombino104/tombino104-store).

Dietro Cloudflare Tunnel i WebSocket funzionano senza configurazioni extra.

## Licenze di terze parti

Three.js (MIT, `public/vendor/three.LICENSE`); font Alfa Slab One, Barlow Condensed e Caveat (SIL Open Font License 1.1),
distribuiti da `@fontsource`.
 
