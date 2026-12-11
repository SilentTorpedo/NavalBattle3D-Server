// Server di Naval Battle 3D — smista i messaggi tra due giocatori.
// Non conosce le regole del gioco: crea stanze con un codice,
// abbina i due giocatori e passa i messaggi dall'uno all'altro.
//
// AVVIO IN LOCALE (per provare sul tuo computer):
//   1. Installa Node.js da https://nodejs.org
//   2. In questa cartella:  npm install
//   3. Poi:                 node server.js
// Il server ascolta sulla porta 8765 (o quella di process.env.PORT,
// quando lo metteremo su un hosting vero per giocare da internet).

const { WebSocketServer } = require("ws");

const PORTA = process.env.PORT || 8765;
const server = new WebSocketServer({ port: PORTA });
const stanze = new Map(); // codice -> [giocatore1, giocatore2]
const codaCasuale = []; // giocatori in attesa di un avversario casuale

function nuovoCodice() {
  const lettere = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let codice = "";
  do {
    codice = "";
    for (let i = 0; i < 4; i++) {
      codice += lettere[Math.floor(Math.random() * lettere.length)];
    }
  } while (stanze.has(codice));
  return codice;
}

function invia(socket, oggetto) {
  if (socket.readyState === socket.OPEN) {
    socket.send(JSON.stringify(oggetto));
  }
}

server.on("connection", (socket) => {
  socket.codiceStanza = null;
  console.log("Giocatore connesso.");

  socket.on("message", (datiGrezzi) => {
    let messaggio;
    try {
      messaggio = JSON.parse(datiGrezzi.toString());
    } catch (e) {
      return;
    }

    if (messaggio.tipo === "crea_stanza") {
      const codice = nuovoCodice();
      stanze.set(codice, [socket]);
      socket.codiceStanza = codice;
      invia(socket, { tipo: "stanza_creata", codice });
      console.log("Stanza creata:", codice);
    } else if (messaggio.tipo === "entra_stanza") {
      const codice = String(messaggio.codice || "").toUpperCase().trim();
      const stanza = stanze.get(codice);
      if (!stanza) {
        invia(socket, { tipo: "errore", testo: "Codice stanza non trovato." });
        return;
      }
      if (stanza.length >= 2) {
        invia(socket, { tipo: "errore", testo: "Stanza gia piena." });
        return;
      }
      stanza.push(socket);
      socket.codiceStanza = codice;
      console.log("Giocatore entrato nella stanza:", codice);
      // Avvisa entrambi: si puo iniziare.
      invia(stanza[0], { tipo: "avversario_entrato", codice });
      invia(socket, { tipo: "avversario_entrato", codice });
    } else if (messaggio.tipo === "cerca_partita") {
      // Avversario casuale: se c'e gia qualcuno in coda, abbina
      // i due in una stanza; altrimenti metti in attesa.
      const altro = codaCasuale.find((s2) => s2 !== socket && s2.readyState === s2.OPEN);
      if (altro) {
        codaCasuale.splice(codaCasuale.indexOf(altro), 1);
        const codice = nuovoCodice();
        stanze.set(codice, [altro, socket]);
        altro.codiceStanza = codice;
        socket.codiceStanza = codice;
        console.log("Partita casuale abbinata, stanza:", codice);
        invia(altro, { tipo: "avversario_entrato", codice });
        invia(socket, { tipo: "avversario_entrato", codice });
      } else {
        if (!codaCasuale.includes(socket)) codaCasuale.push(socket);
        invia(socket, { tipo: "in_coda" });
        console.log("Giocatore in coda per partita casuale. In attesa:", codaCasuale.length);
      }
    } else if (messaggio.tipo === "annulla_ricerca") {
      const indice = codaCasuale.indexOf(socket);
      if (indice !== -1) codaCasuale.splice(indice, 1);
      console.log("Ricerca casuale annullata. In attesa:", codaCasuale.length);
    } else if (messaggio.tipo === "messaggio") {
      // Passa l'evento di gioco all'altro giocatore della stanza.
      const stanza = stanze.get(socket.codiceStanza);
      if (!stanza) return;
      for (const altro of stanza) {
        if (altro !== socket) {
          invia(altro, { tipo: "messaggio", dati: messaggio.dati });
        }
      }
    }
  });

  socket.on("close", () => {
    const indiceCoda = codaCasuale.indexOf(socket);
    if (indiceCoda !== -1) codaCasuale.splice(indiceCoda, 1);
    const stanza = stanze.get(socket.codiceStanza);
    if (stanza) {
      for (const altro of stanza) {
        if (altro !== socket) {
          invia(altro, { tipo: "avversario_uscito" });
        }
      }
      stanze.delete(socket.codiceStanza);
      console.log("Stanza chiusa:", socket.codiceStanza);
    }
    console.log("Giocatore disconnesso.");
  });
});

console.log("Server Naval Battle 3D in ascolto sulla porta", PORTA);
