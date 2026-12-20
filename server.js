// Server condiviso dei giochi di Erjon (Naval Battle 3D, Puntini e
// Quadretti, Il Pozzo, ...). Non conosce le regole: crea stanze con
// un codice, abbina giocatori DELLO STESSO GIOCO e passa i messaggi.
//
// Ogni richiesta porta "gioco" (es. "naval", "puntini", "carte"): le
// code casuali sono separate per gioco e in una stanza si entra solo
// se il gioco coincide. I vecchi client senza "gioco" valgono "naval".
//
// Stanze da 2 (Naval, Puntini, vecchi client): come prima, quando il
// secondo entra arriva "avversario_entrato" a tutti e due.
//
// Stanze con "maxGiocatori" > 2 (Il Pozzo: 4): la stanza aspetta di
// riempirsi (prioritario da 4), ma se tutti i presenti (almeno 2)
// confermano con {tipo:"conferma_avvio", pronto:true} la partita
// parte subito anche in 2 o 3. Al raggiungimento del massimo parte
// da sola. La partenza e' {tipo:"partita_iniziata", codice,
// giocatori, tuo_indice, seme}: stesso seme per tutti i telefoni.
// Prima della partenza ogni cambiamento manda "stanza_aggiornata"
// {codice, giocatori, max, conferme, tuo_indice, io_confermato}.
// Se uno entra o esce dalla lobby, le conferme si azzerano: bisogna
// riconfermare, cosi' nessuno parte a sorpresa.
// Durante la partita, se uno esce gli altri ricevono
// {tipo:"giocatore_uscito", indice} e la stanza resta per loro
// (gli indici non cambiano); in 2 resta "avversario_uscito".
//
// AVVIO IN LOCALE: npm install, poi node server.js (porta 8765).

const { WebSocketServer } = require("ws");

const PORTA = process.env.PORT || 8765;
const server = new WebSocketServer({ port: PORTA });
// codice -> { gioco, max, casuale, iniziata, giocatori: [socket|null],
//             pronti: Set<socket> }
const stanze = new Map();
const codeCasuali = new Map(); // gioco -> [socket in attesa] (stanze da 2)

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
  if (socket && socket.readyState === socket.OPEN) {
    socket.send(JSON.stringify(oggetto));
  }
}

function giocoDi(messaggio) {
  return String(messaggio.gioco || "naval").toLowerCase();
}

function maxDi(messaggio) {
  const max = parseInt(messaggio.maxGiocatori, 10);
  if (!Number.isFinite(max)) return 2;
  return Math.min(4, Math.max(2, max));
}

function presenti(stanza) {
  return stanza.giocatori.filter((s) => s !== null);
}

function mandaAggiornamento(codice, stanza) {
  stanza.giocatori.forEach((socket, indice) => {
    if (!socket) return;
    invia(socket, {
      tipo: "stanza_aggiornata",
      codice,
      giocatori: presenti(stanza).length,
      max: stanza.max,
      conferme: stanza.pronti.size,
      tuo_indice: indice,
      io_confermato: stanza.pronti.has(socket),
    });
  });
}

function faiPartire(codice, stanza) {
  if (stanza.iniziata) return;
  stanza.iniziata = true;
  const seme = Math.floor(Math.random() * 2000000000);
  const n = presenti(stanza).length;
  stanza.giocatori.forEach((socket, indice) => {
    if (!socket) return;
    invia(socket, {
      tipo: "partita_iniziata",
      codice,
      giocatori: n,
      tuo_indice: indice,
      seme,
    });
  });
  console.log("Partita iniziata, stanza:", codice, "gioco:", stanza.gioco,
    "giocatori:", n);
}

function controllaPartenza(codice, stanza) {
  const n = presenti(stanza).length;
  if (n >= stanza.max) {
    faiPartire(codice, stanza); // piena: si parte da soli
  } else if (stanza.max > 2 && n >= 2 && stanza.pronti.size >= n) {
    faiPartire(codice, stanza); // tutti hanno confermato AVVIA IL GIOCO
  }
}

function entraInStanza(socket, codice, stanza) {
  socket.gioco = stanza.gioco;
  stanza.giocatori.push(socket);
  socket.codiceStanza = codice;
  stanza.pronti.clear(); // chi c'era deve riconfermare
  if (stanza.max <= 2) {
    if (stanza.giocatori.length >= 2) {
      stanza.iniziata = true;
      for (const s of stanza.giocatori) {
        invia(s, { tipo: "avversario_entrato", codice });
      }
    }
  } else {
    mandaAggiornamento(codice, stanza);
    controllaPartenza(codice, stanza);
  }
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
      const stanza = {
        gioco: socket.gioco,
        max: maxDi(messaggio),
        casuale: false,
        iniziata: false,
        giocatori: [],
        pronti: new Set(),
      };
      stanze.set(codice, stanza);
      invia(socket, { tipo: "stanza_creata", codice });
      entraInStanza(socket, codice, stanza);
      console.log("Stanza creata:", codice, "gioco:", socket.gioco,
        "max:", stanza.max);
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
      if (stanza.iniziata || presenti(stanza).length >= stanza.max) {
        invia(socket, { tipo: "errore", testo: "Stanza gia piena." });
        return;
      }
      console.log("Giocatore entrato nella stanza:", codice);
      entraInStanza(socket, codice, stanza);
    } else if (messaggio.tipo === "cerca_partita") {
      socket.gioco = giocoDi(messaggio);
      const max = maxDi(messaggio);
      if (max > 2) {
        // Casuale fino a 4: si riempie prima la stanza in attesa.
        let codiceTrovato = null;
        let stanzaTrovata = null;
        for (const [codice, stanza] of stanze) {
          if (stanza.gioco === socket.gioco && stanza.casuale
              && !stanza.iniziata && presenti(stanza).length < stanza.max) {
            codiceTrovato = codice;
            stanzaTrovata = stanza;
            break;
          }
        }
        if (!stanzaTrovata) {
          codiceTrovato = nuovoCodice();
          stanzaTrovata = {
            gioco: socket.gioco,
            max,
            casuale: true,
            iniziata: false,
            giocatori: [],
            pronti: new Set(),
          };
          stanze.set(codiceTrovato, stanzaTrovata);
          console.log("Stanza casuale creata:", codiceTrovato,
            "gioco:", socket.gioco, "max:", max);
        }
        entraInStanza(socket, codiceTrovato, stanzaTrovata);
        return;
      }
      const coda = codeCasuali.get(socket.gioco) || [];
      const altro = coda.find((s2) => s2 !== socket && s2.readyState === s2.OPEN);
      if (altro) {
        coda.splice(coda.indexOf(altro), 1);
        codeCasuali.set(socket.gioco, coda);
        const codice = nuovoCodice();
        const stanza = {
          gioco: socket.gioco,
          max: 2,
          casuale: true,
          iniziata: false,
          giocatori: [],
          pronti: new Set(),
        };
        stanze.set(codice, stanza);
        entraInStanza(altro, codice, stanza);
        entraInStanza(socket, codice, stanza);
        console.log("Partita casuale abbinata, stanza:", codice, "gioco:", socket.gioco);
      } else {
        if (!coda.includes(socket)) coda.push(socket);
        codeCasuali.set(socket.gioco, coda);
        invia(socket, { tipo: "in_coda" });
        console.log("In coda per", socket.gioco + ". In attesa:", coda.length);
      }
    } else if (messaggio.tipo === "conferma_avvio") {
      const stanza = stanze.get(socket.codiceStanza);
      if (!stanza || stanza.iniziata || stanza.max <= 2) return;
      if (messaggio.pronto) stanza.pronti.add(socket);
      else stanza.pronti.delete(socket);
      mandaAggiornamento(socket.codiceStanza, stanza);
      controllaPartenza(socket.codiceStanza, stanza);
    } else if (messaggio.tipo === "annulla_ricerca") {
      for (const coda of codeCasuali.values()) {
        const indice = coda.indexOf(socket);
        if (indice !== -1) coda.splice(indice, 1);
      }
    } else if (messaggio.tipo === "messaggio") {
      const stanza = stanze.get(socket.codiceStanza);
      if (!stanza) return;
      for (const altro of stanza.giocatori) {
        if (altro && altro !== socket) {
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
    const codice = socket.codiceStanza;
    const stanza = stanze.get(codice);
    if (stanza) {
      const indice = stanza.giocatori.indexOf(socket);
      if (!stanza.iniziata) {
        // Uscito dalla lobby: si toglie, conferme azzerate, gli
        // altri ricevono la stanza aggiornata coi nuovi indici.
        if (indice !== -1) stanza.giocatori.splice(indice, 1);
        stanza.pronti.clear();
        if (stanza.giocatori.length === 0) {
          stanze.delete(codice);
          console.log("Stanza vuota chiusa:", codice);
        } else {
          mandaAggiornamento(codice, stanza);
        }
      } else if (stanza.max <= 2) {
        for (const altro of stanza.giocatori) {
          if (altro && altro !== socket) {
            invia(altro, { tipo: "avversario_uscito" });
          }
        }
        stanze.delete(codice);
        console.log("Stanza chiusa:", codice);
      } else {
        // Partita in 3-4: gli altri continuano, gli indici restano.
        if (indice !== -1) stanza.giocatori[indice] = null;
        stanza.pronti.delete(socket);
        for (const altro of stanza.giocatori) {
          if (altro) invia(altro, { tipo: "giocatore_uscito", indice });
        }
        if (presenti(stanza).length <= 1) stanze.delete(codice);
        console.log("Giocatore", indice, "uscito dalla stanza:", codice);
      }
    }
    console.log("Giocatore disconnesso.");
  });
});

console.log("Server condiviso in ascolto sulla porta", PORTA);
