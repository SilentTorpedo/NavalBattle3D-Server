// Server condiviso dei giochi di Erjon (Naval Battle 3D, Puntini e
// Quadretti, ...). Non conosce le regole: crea stanze con un codice,
// abbina due giocatori DELLO STESSO GIOCO e passa i messaggi.
//
// Ogni richiesta porta "gioco" (es. "naval", "puntini"): le code
// casuali sono separate per gioco e in una stanza si entra solo se
// il gioco coincide. I vecchi client senza "gioco" valgono "naval".
//
// AVVIO IN LOCALE: npm install, poi node server.js (porta 8765).

const { WebSocketServer } = require("ws");

const PORTA = process.env.PORT || 8765;
const server = new WebSocketServer({ port: PORTA });
const stanze = new Map(); // codice -> { gioco, giocatori: [s1, s2] }
const codeCasuali = new Map(); // gioco -> [socket in attesa]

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

function giocoDi(messaggio) {
  return String(messaggio.gioco || "naval").toLowerCase();
}

server.on("connection", (socket) => {
  socket.codiceStanza = null;
  socket.gioco = null;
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
      socket.gioco = giocoDi(messaggio);
      stanze.set(codice, { gioco: socket.gioco, giocatori: [socket] });
      socket.codiceStanza = codice;
      invia(socket, { tipo: "stanza_creata", codice });
      console.log("Stanza creata:", codice, "gioco:", socket.gioco);
    } else if (messaggio.tipo === "entra_stanza") {
      const codice = String(messaggio.codice || "").toUpperCase().trim();
      const stanza = stanze.get(codice);
      if (!stanza) {
        invia(socket, { tipo: "errore", testo: "Codice stanza non trovato." });
        return;
      }
      if (stanza.gioco !== giocoDi(messaggio)) {
        invia(socket, { tipo: "errore", testo: "Questa stanza e di un altro gioco." });
        return;
      }
      if (stanza.giocatori.length >= 2) {
        invia(socket, { tipo: "errore", testo: "Stanza gia piena." });
        return;
      }
      socket.gioco = stanza.gioco;
      stanza.giocatori.push(socket);
      socket.codiceStanza = codice;
      console.log("Giocatore entrato nella stanza:", codice);
      invia(stanza.giocatori[0], { tipo: "avversario_entrato", codice });
      invia(socket, { tipo: "avversario_entrato", codice });
    } else if (messaggio.tipo === "cerca_partita") {
      socket.gioco = giocoDi(messaggio);
      const coda = codeCasuali.get(socket.gioco) || [];
      const altro = coda.find((s2) => s2 !== socket && s2.readyState === s2.OPEN);
      if (altro) {
        coda.splice(coda.indexOf(altro), 1);
        codeCasuali.set(socket.gioco, coda);
        const codice = nuovoCodice();
        stanze.set(codice, { gioco: socket.gioco, giocatori: [altro, socket] });
        altro.codiceStanza = codice;
        socket.codiceStanza = codice;
        console.log("Partita casuale abbinata, stanza:", codice, "gioco:", socket.gioco);
        invia(altro, { tipo: "avversario_entrato", codice });
        invia(socket, { tipo: "avversario_entrato", codice });
      } else {
        if (!coda.includes(socket)) coda.push(socket);
        codeCasuali.set(socket.gioco, coda);
        invia(socket, { tipo: "in_coda" });
        console.log("In coda per", socket.gioco + ". In attesa:", coda.length);
      }
    } else if (messaggio.tipo === "annulla_ricerca") {
      for (const coda of codeCasuali.values()) {
        const indice = coda.indexOf(socket);
        if (indice !== -1) coda.splice(indice, 1);
      }
    } else if (messaggio.tipo === "messaggio") {
      const stanza = stanze.get(socket.codiceStanza);
      if (!stanza) return;
      for (const altro of stanza.giocatori) {
        if (altro !== socket) {
          invia(altro, { tipo: "messaggio", dati: messaggio.dati });
        }
      }
    }
  });

  socket.on("close", () => {
    for (const coda of codeCasuali.values()) {
      const indice = coda.indexOf(socket);
      if (indice !== -1) coda.splice(indice, 1);
    }
    const stanza = stanze.get(socket.codiceStanza);
    if (stanza) {
      for (const altro of stanza.giocatori) {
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

console.log("Server condiviso in ascolto sulla porta", PORTA);
