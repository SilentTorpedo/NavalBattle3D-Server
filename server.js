// Server condiviso dei giochi di Erjon (Naval Battle 3D, Puntini e
// Quadretti, Il Pozzo, Il Bugiardo, Murlan). Non conosce le regole: crea
// stanze con
// un codice, abbina giocatori DELLO STESSO GIOCO e passa i messaggi.
//
// Ogni richiesta porta "gioco" (es. "naval", "puntini", "carte",
// "bugiardo"): le
// code casuali sono separate per gioco e in una stanza si entra solo
// se il gioco coincide. I vecchi client senza "gioco" valgono "naval".
//
// Stanze da 2 (Naval, Puntini, vecchi client): come prima, quando il
// secondo entra arriva "avversario_entrato" a tutti e due; se uno
// esce, l'altro riceve "avversario_uscito" e la stanza si chiude.
//
// Stanze con "maxGiocatori" > 2 (Il Pozzo e Il Bugiardo: 4): la
// stanza aspetta di
// riempirsi (prioritario da 4), ma se tutti i presenti (almeno 2)
// confermano con {tipo:"conferma_avvio", pronto:true} la partita
// parte subito anche in 2 o 3. Al raggiungimento del massimo parte
// da sola. La partenza e' {tipo:"partita_iniziata", codice,
// giocatori, tuo_indice, seme, token_rientro}: stesso seme per tutti,
// token di rientro DIVERSO e segreto per ogni posto (giochi
// completi: Il Pozzo e Il Bugiardo).
// Prima della partenza ogni cambiamento manda "stanza_aggiornata"
// {codice, giocatori, max, conferme, tuo_indice, io_confermato}.
// Se uno entra o esce dalla lobby, le conferme si azzerano.
//
// GIOCHI COMPLETI (Il Pozzo "carte", Il Bugiardo "bugiardo"),
// partita iniziata:
// - PAUSA ONLINE: {tipo:"pausa_online"} mette in pausa tutta la
//   partita per 90 secondi (scadenza decisa dal server). Tutti
//   ricevono {tipo:"pausa_online", indice, secondi:90}. Chi ha
//   pausato puo' riprendere prima con {tipo:"ripresa_online"};
//   alla scadenza il server manda a tutti {tipo:"ripresa_online",
//   indice, scaduta:true}. Una pausa alla volta: una seconda
//   richiesta durante la pausa NON riavvia il conto.
// - DISCONNESSIONE: se la connessione cade senza abbandono, il
//   posto resta riservato e gli altri ricevono
//   {tipo:"giocatore_disconnesso", indice} (il client fa giocare
//   l'IA media su quel posto). La stanza NON si chiude, nemmeno
//   in 2 giocatori.
// - RIENTRO: {tipo:"rientra_partita", gioco, codice,
//   indice, token} rimette il giocatore al suo posto se il token
//   e' quello del posto e non ha abbandonato. Riceve
//   {tipo:"rientro_accettato", codice, giocatori, tuo_indice,
//   pausa} e poi lo snapshot del tavolo; gli altri ricevono
//   {tipo:"giocatore_rientrato", indice} e una
//   {tipo:"richiesta_snapshot", per_indice} per mandare lo stato
//   aggiornato. Se nessuno e' collegato, il server manda l'ultimo
//   snapshot salvato dal client ospite ({tipo:"salva_snapshot"}).
//   Nello snapshot le mani coperte altrui sono ridotte a conteggio:
//   ognuno riceve esatta la propria mano e quelle dei posti
//   computer (IA aggiunta, abbandonati, disconnessi, sostituiti),
//   cosi' chi rientra puo' eseguire le mosse IA. Il Bugiardo:
//   anche pila centrale, carte tolte e carte dichiarate coperte
//   sono ridotte a conteggio (le carte aperte in una sfida le
//   manda il client nell'evento, le vedono tutti).
// - ABBANDONO: {tipo:"abbandona_partita"} e' definitivo: token
//   annullato, niente rientro, gli altri ricevono
//   {tipo:"giocatore_abbandonato", indice} e il client fa giocare
//   l'IA media su quel posto fino alla classifica (anche in 2).
// - FINE: {tipo:"partita_finita"} chiude la partita: un rientro
//   dopo riceve {tipo:"partita_non_disponibile"}.
//
// AMICI (Murlan "murlan", Il Pozzo "carte", Il Bugiardo
// "bugiardo"): ID giocatore persistente sul telefono
// (MRL-/POZ-/BUG-XXXX-XXXX, uno per gioco) + segreto locale. Il server tiene in
// memoria presenza, richieste e inviti: registra_giocatore,
// aggiorna_amici, richiesta_amico, risposta_amico, rimuovi_amico,
// invito_partita. Le liste amici restano salvate sul telefono e
// vengono ridichiarate a ogni registrazione, quindi un riavvio del
// server non le cancella; richieste non ancora consegnate si
// perdono col riavvio. L'invito esterno (WhatsApp/copia) lo fa il
// client con codice stanza + ID, senza passare dal server.
//
// AVVIO IN LOCALE: npm install, poi node server.js (porta 8765).

const { WebSocketServer } = require("ws");
const crypto = require("crypto");
const http = require("http");
const https = require("https");

const PORTA = process.env.PORT || 8765;
const TEMPO_PAUSA_ONLINE_MS = parseInt(process.env.POZZO_PAUSA_MS, 10)
  || 90 * 1000; // 1 minuto e 30 secondi (variabile solo per i test)
const PULIZIA_PARTITA_MS = 2 * 60 * 60 * 1000; // stanza ferma da 2 ore
const PULIZIA_FINITA_MS = 10 * 60 * 1000; // partita finita: 10 minuti
// SEGNALA UN PROBLEMA: i giochi mandano qui la segnalazione e il
// server la inoltra a FormSubmit con Referer/Origin veri. Da app
// nativa Godot quelle intestazioni mancano e FormSubmit rifiuta
// in silenzio (HTTP 200 con success:"false"): era il motivo per
// cui le segnalazioni non arrivavano. L'indirizzo di destinazione
// resta solo sul server, mai mostrato ai giocatori.
// ATTENZIONE: la prima volta FormSubmit manda a quell'indirizzo
// una email "Activate Form": finche' non viene cliccata, risponde
// success:"false" e qui restituiamo 503 con activation:true.
const EMAIL_SEGNALAZIONI = process.env.EMAIL_SEGNALAZIONI
  || "silentorpedo94@gmail.com";
const URL_PUBBLICO = process.env.URL_PUBBLICO
  || "https://navalbattle3d-server.onrender.com";
const inviiSegnala = new Map(); // ip -> [tempi] anti-spam

function rispondiJson(res, codice, oggetto) {
  const corpo = JSON.stringify(oggetto);
  res.writeHead(codice, { "Content-Type": "application/json",
    "Content-Length": Buffer.byteLength(corpo) });
  res.end(corpo);
}

function inoltraSegnalazione(dati, res) {
  const payload = JSON.stringify({
    email: dati.email,
    message: dati.message,
    gioco: dati.gioco,
    lingua: dati.lingua || dati.lingua_gioco || "",
    _subject: dati._subject || (dati.gioco + " - Segnalazione problema"),
    _template: "table",
    _captcha: "false",
    _url: URL_PUBBLICO + "/",
  });
  const destinazione = process.env.FORMSUBMIT_URL
    || ("https://formsubmit.co/ajax/" + EMAIL_SEGNALAZIONI);
  const url = new URL(destinazione);
  const richiesta = (url.protocol === "http:" ? http : https).request({
    hostname: url.hostname,
    port: url.port || (url.protocol === "http:" ? 80 : 443),
    path: url.pathname + url.search,
    method: "POST",
    timeout: 15000,
    headers: {
      "Content-Type": "application/json",
      Accept: "application/json",
      "Content-Length": Buffer.byteLength(payload),
      Referer: URL_PUBBLICO + "/",
      Origin: URL_PUBBLICO,
      "User-Agent": "SilentTorpedo-Games/1.0",
    },
  }, (risposta) => {
    let corpo = "";
    risposta.on("data", (pezzo) => { corpo += pezzo; });
    risposta.on("end", () => {
      let esito = null;
      try { esito = JSON.parse(corpo); } catch (e) { /* non JSON */ }
      const ok = esito && (esito.success === true
        || String(esito.success) === "true");
      if (ok) {
        rispondiJson(res, 200, { success: true });
      } else {
        const messaggio = esito && esito.message
          ? String(esito.message) : "Invio non riuscito";
        console.log("Segnalazione rifiutata da FormSubmit:",
          messaggio.slice(0, 160));
        rispondiJson(res, 503, { success: false,
          activation: /activ/i.test(messaggio), message: messaggio });
      }
    });
  });
  richiesta.on("timeout", () => richiesta.destroy(new Error("timeout")));
  richiesta.on("error", (errore) => {
    console.log("Segnalazione: errore inoltro:", errore.message);
    rispondiJson(res, 502, { success: false,
      message: "Server email non raggiungibile" });
  });
  richiesta.end(payload);
}

const serverHttp = http.createServer((req, res) => {
  if (req.method === "GET" && (req.url === "/" || req.url === "/salute")) {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("OK");
    return;
  }
  if (req.method !== "POST" || req.url !== "/segnala-problema") {
    rispondiJson(res, 404, { success: false, message: "Non trovato" });
    return;
  }
  const ip = String(req.headers["x-forwarded-for"] || req.socket.remoteAddress || "")
    .split(",")[0].trim();
  const ora = Date.now();
  const recenti = (inviiSegnala.get(ip) || [])
    .filter((t) => ora - t < 10 * 60 * 1000);
  if (recenti.length >= 5) {
    rispondiJson(res, 429, { success: false,
      message: "Troppe segnalazioni, riprova tra poco" });
    return;
  }
  let corpo = "";
  req.on("data", (pezzo) => {
    corpo += pezzo;
    if (corpo.length > 16384) req.destroy();
  });
  req.on("end", () => {
    let dati;
    try { dati = JSON.parse(corpo); } catch (e) {
      rispondiJson(res, 400, { success: false, message: "Dati non validi" });
      return;
    }
    const email = String(dati.email || "").trim().slice(0, 120);
    const messaggio = String(dati.message || "").trim().slice(0, 4000);
    const gioco = String(dati.gioco || "Gioco").trim().slice(0, 60);
    if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email) || !messaggio) {
      rispondiJson(res, 400, { success: false,
        message: "Email o messaggio non validi" });
      return;
    }
    recenti.push(ora);
    inviiSegnala.set(ip, recenti);
    inoltraSegnalazione({ email, message: messaggio, gioco,
      lingua: String(dati.lingua || dati.lingua_gioco || "").slice(0, 20),
      _subject: String(dati._subject || "").slice(0, 120) }, res);
  });
});
const server = new WebSocketServer({ server: serverHttp });
serverHttp.listen(PORTA);
// Giochi con stanza fino a 4, votazione IA, pausa online,
// rientro col token e snapshot: Il Pozzo, Il Bugiardo e Murlan.
const GIOCHI_COMPLETI = new Set(["carte", "bugiardo", "murlan"]);
function giocoCompleto(gioco) {
  return GIOCHI_COMPLETI.has(gioco);
}
// codice -> { gioco, max, casuale, iniziata, finita, nGiocatori,
//   posti: [{socket, tokenHash, abbandonato, nome}],
//   pronti: Set<socket>, pausa: {indice, scadenza, timer}|null,
//   snapshot: {stato, contatore}|null, timerPulizia }
const stanze = new Map();
const codeCasuali = new Map(); // gioco -> [socket in attesa] (stanze da 2)
// Amici: "gioco:id" -> {segretoHash, nome, avatar, socket,
// amici:Set<id dichiarati>, richieste:Set<id in attesa>}.
// Registri separati per gioco: un ID Pozzo non invita in Murlan.
const giocatoriAmici = new Map();
const ID_AMICI_RE = /^(MRL|POZ|BUG)-[A-Z2-9]{4}-[A-Z2-9]{4}$/;
const PREFISSO_ID = { murlan: "MRL", carte: "POZ", bugiardo: "BUG" };
function chiaveGiocatore(gioco, id) { return gioco + ":" + id; }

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

function nuovoPosto(socket, giocatoreId = "") {
  return { socket, tokenHash: null, abbandonato: false, nome: "",
    giocatoreId: idAmicoValido(giocatoreId) ? giocatoreId : "" };
}

function idAmicoValido(id, gioco) {
  if (typeof id !== "string" || !ID_AMICI_RE.test(id)) return false;
  return !gioco || id.startsWith(PREFISSO_ID[gioco] + "-");
}

function profiloPubblico(gioco, id) {
  const g = giocatoriAmici.get(chiaveGiocatore(gioco, id));
  return { id, nome: g ? g.nome : "", avatar: g ? g.avatar : -1,
    online: Boolean(g && g.socket && g.socket.readyState === g.socket.OPEN) };
}

function statoAmiciDi(gioco, g) {
  return [...g.amici].map((id) => profiloPubblico(gioco, id));
}

function avvisaPresenza(gioco, id) {
  const profilo = profiloPubblico(gioco, id);
  for (const [chiave, altro] of giocatoriAmici) {
    if (chiave !== chiaveGiocatore(gioco, id)
        && chiave.startsWith(gioco + ":")
        && altro.amici.has(id) && altro.socket) {
      invia(altro.socket, { tipo: "amico_stato", amico: profilo });
    }
  }
}

function idsAmiciValidi(valore, proprioId, gioco) {
  const ids = [];
  if (!Array.isArray(valore)) return ids;
  for (const id of valore) {
    if (idAmicoValido(id, gioco) && id !== proprioId
        && !ids.includes(id) && ids.length < 50) ids.push(id);
  }
  return ids;
}

function collegati(stanza) {
  return stanza.posti.filter((p) => p.socket !== null);
}

function mandaATutti(stanza, oggetto, tranneIndice = -1) {
  stanza.posti.forEach((posto, indice) => {
    if (indice !== tranneIndice) invia(posto.socket, oggetto);
  });
}

function mandaAggiornamento(codice, stanza) {
  stanza.posti.forEach((posto, indice) => {
    if (!posto.socket) return;
    invia(posto.socket, {
      tipo: "stanza_aggiornata",
      codice,
      giocatori: collegati(stanza).length,
      max: stanza.max,
      conferme: stanza.pronti.size,
      scelta_ia: Boolean(stanza.sceltaIa),
      casuale: Boolean(stanza.casuale),
      tuo_indice: indice,
      io_confermato: stanza.pronti.has(posto.socket),
    });
  });
}

function hashToken(token) {
  return crypto.createHash("sha256").update(String(token)).digest("hex");
}

function tokenValido(posto, token) {
  if (!posto || posto.abbandonato || !posto.tokenHash || !token) return false;
  const a = Buffer.from(hashToken(token));
  const b = Buffer.from(posto.tokenHash);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

function programmaPulizia(codice, stanza, ms) {
  if (stanza.timerPulizia) clearTimeout(stanza.timerPulizia);
  stanza.timerPulizia = setTimeout(() => {
    if (stanze.get(codice) === stanza) {
      chiudiStanza(codice, stanza);
      console.log("Stanza chiusa per inattivita':", codice);
    }
  }, ms);
  if (stanza.timerPulizia.unref) stanza.timerPulizia.unref();
}

function chiudiStanza(codice, stanza) {
  if (stanza.pausa && stanza.pausa.timer) clearTimeout(stanza.pausa.timer);
  if (stanza.timerPulizia) clearTimeout(stanza.timerPulizia);
  stanza.pausa = null;
  stanze.delete(codice);
}

function faiPartire(codice, stanza, aggiungiIa = false) {
  if (stanza.iniziata) return;
  stanza.iniziata = true;
  stanza.sceltaIa = false;
  if (stanza.timerVotoIa) clearTimeout(stanza.timerVotoIa);
  stanza.timerVotoIa = null;
  const seme = Math.floor(Math.random() * 2000000000);
  const umani = collegati(stanza).length;
  // Posti IA aggiunti dall'host: la partita diventa da 4, ma i
  // posti veri (socket/token) restano solo quelli umani.
  const n = aggiungiIa ? stanza.max : umani;
  stanza.nGiocatori = n;
  stanza.umani = umani;
  stanza.posti.forEach((posto, indice) => {
    if (!posto.socket) return;
    const oggetto = {
      tipo: "partita_iniziata",
      codice,
      giocatori: n,
      umani,
      tuo_indice: indice,
      seme,
      casuale: Boolean(stanza.casuale),
    };
    if (giocoCompleto(stanza.gioco)) {
      // Token segreto del posto: serve per rientrare se la
      // connessione cade. Il server ne tiene solo l'impronta.
      const token = crypto.randomBytes(24).toString("hex");
      posto.tokenHash = hashToken(token);
      oggetto.token_rientro = token;
    }
    invia(posto.socket, oggetto);
  });
  if (giocoCompleto(stanza.gioco)) programmaPulizia(codice, stanza, PULIZIA_PARTITA_MS);
  console.log("Partita iniziata, stanza:", codice, "gioco:", stanza.gioco,
    "giocatori:", n, "umani:", umani);
}

function controllaPartenza(codice, stanza) {
  const n = collegati(stanza).length;
  if (n >= stanza.max) {
    faiPartire(codice, stanza); // piena: si parte da soli
  } else if (stanza.max > 2 && n >= 2 && stanza.pronti.size >= n) {
    // Tutti hanno confermato in 2 o 3 (giochi completi): prima di
    // partire
    // l'host sceglie se riempire i posti vuoti con l'IA fino a 4.
    if (giocoCompleto(stanza.gioco) && !stanza.sceltaIa) {
      // Votazione posti IA: tutti votano, basta il 50%
      // (in 2 basta 1 voto, in 3 ne servono 2). Chi non vota
      // entro 20 secondi conta come PARTI COSI'.
      stanza.sceltaIa = true;
      stanza.votiIa = new Map();
      stanza.scadenzaVotoIa = Date.now() + 20000;
      mandaATutti(stanza, { tipo: "scelta_ia", codice, umani: n,
        voti_ia: 0, secondi: 20 });
      stanza.timerVotoIa = setTimeout(() => {
        if (stanze.get(codice) === stanza && stanza.sceltaIa
            && !stanza.iniziata) {
          faiPartire(codice, stanza, false);
        }
      }, 20000);
      if (stanza.timerVotoIa.unref) stanza.timerVotoIa.unref();
    } else if (!giocoCompleto(stanza.gioco)) {
      faiPartire(codice, stanza);
    }
  }
}

function entraInStanza(socket, codice, stanza, giocatoreId = "") {
  socket.gioco = stanza.gioco;
  stanza.posti.push(nuovoPosto(socket, giocatoreId));
  socket.codiceStanza = codice;
  stanza.pronti.clear(); // chi c'era deve riconfermare
  stanza.sceltaIa = false; // entrato qualcuno: votazione annullata
  stanza.votiIa.clear();
  if (stanza.timerVotoIa) clearTimeout(stanza.timerVotoIa);
  if (stanza.max <= 2) {
    if (stanza.posti.length >= 2) {
      stanza.iniziata = true;
      stanza.nGiocatori = 2;
      mandaATutti(stanza, { tipo: "avversario_entrato", codice });
    }
  } else {
    mandaAggiornamento(codice, stanza);
    controllaPartenza(codice, stanza);
  }
}

function nuovaStanza(gioco, max, casuale) {
  return {
    gioco,
    max,
    casuale,
    iniziata: false,
    finita: false,
    nGiocatori: 0,
    posti: [],
    pronti: new Set(),
    sceltaIa: false,
    votiIa: new Map(),
    timerVotoIa: null,
    umani: 0,
    pausa: null,
    snapshot: null,
    timerPulizia: null,
  };
}

// Snapshot per un destinatario: mani coperte altrui solo conteggio;
// esatte la propria mano e quelle dei posti computer (IA aggiunta,
// abbandonati, disconnessi, sostituiti: le gioca un client, e chi
// rientra deve poterle eseguire). Il resto dello stato e' pubblico,
// tranne le parti coperte de Il Bugiardo (pila centrale, carte
// tolte, carte dichiarate non ancora aperte): solo conteggio.
function snapshotPer(stato, indice) {
  if (!stato || typeof stato !== "object") return null;
  const copia = Object.assign({}, stato);
  const mani = Array.isArray(stato.mani) ? stato.mani : [];
  copia.mani_conteggi = mani.map((m) => (Array.isArray(m) ? m.length : 0));
  copia.mano_propria = Array.isArray(mani[indice]) ? mani[indice] : [];
  const abbandonati = Array.isArray(stato.abbandonati)
    ? stato.abbandonati : [];
  copia.mani_esatte = {};
  mani.forEach((mano, i) => {
    const postoComputer = (Array.isArray(stato.posti_ia)
        && stato.posti_ia[i])
      || abbandonati.includes(i)
      || (Array.isArray(stato.disconnessi) && stato.disconnessi[i])
      || (Array.isArray(stato.sostituiti) && stato.sostituiti[i]);
    if (i !== indice && postoComputer && Array.isArray(mano)) {
      copia.mani_esatte[String(i)] = mano;
    }
  });
  delete copia.mani;
  for (const chiave of ["pila", "tolte", "carte_dichiarate"]) {
    if (Array.isArray(stato[chiave])) {
      copia[chiave + "_conteggio"] = stato[chiave].length;
      delete copia[chiave];
    }
  }
  return copia;
}

function pausaPubblica(stanza) {
  if (!stanza.pausa) return null;
  return {
    indice: stanza.pausa.indice,
    secondi_rimasti: Math.max(0,
      Math.round((stanza.pausa.scadenza - Date.now()) / 1000)),
  };
}

function terminaPausa(codice, stanza, scaduta) {
  if (!stanza.pausa) return;
  const indice = stanza.pausa.indice;
  if (stanza.pausa.timer) clearTimeout(stanza.pausa.timer);
  stanza.pausa = null;
  mandaATutti(stanza, { tipo: "ripresa_online", indice, scaduta: !!scaduta });
  console.log("Pausa finita, stanza:", codice, scaduta ? "(scaduta)" : "");
}

function indiceDiSocket(stanza, socket) {
  return stanza.posti.findIndex((p) => p.socket === socket);
}

server.on("connection", (socket) => {
  socket.codiceStanza = null;
  socket.gioco = null;
  socket.giocatoreId = null; // socket presenza amici
  socket.giocoAmici = null;
  console.log("Giocatore connesso.");

  socket.on("message", (datiGrezzi) => {
    let messaggio;
    try {
      messaggio = JSON.parse(datiGrezzi.toString());
    } catch (e) {
      return;
    }
    const stanzaCorrente = stanze.get(socket.codiceStanza);
    if (stanzaCorrente && stanzaCorrente.iniziata
        && giocoCompleto(stanzaCorrente.gioco)
        && !stanzaCorrente.finita) {
      programmaPulizia(socket.codiceStanza, stanzaCorrente, PULIZIA_PARTITA_MS);
    }


    if (messaggio.tipo === "registra_giocatore"
        || messaggio.tipo === "aggiorna_amici"
        || messaggio.tipo === "richiesta_amico"
        || messaggio.tipo === "risposta_amico"
        || messaggio.tipo === "rimuovi_amico"
        || messaggio.tipo === "invito_partita") {
      const giocoAmici = giocoDi(messaggio);
      if (!PREFISSO_ID[giocoAmici]) return;
      if (messaggio.tipo === "registra_giocatore") {
        const id = String(messaggio.id || "").toUpperCase().trim();
        const segreto = String(messaggio.segreto || "");
        if (!idAmicoValido(id, giocoAmici) || segreto.length < 16
            || segreto.length > 128) {
          invia(socket, { tipo: "errore_id" });
          return;
        }
        let g = giocatoriAmici.get(chiaveGiocatore(giocoAmici, id));
        if (g && g.segretoHash
            && hashToken(segreto) !== g.segretoHash) {
          invia(socket, { tipo: "errore_id" }); // ID di un altro
          return;
        }
        if (!g) {
          g = { segretoHash: null, nome: "", avatar: -1, socket: null,
            amici: new Set(), richieste: new Set() };
          giocatoriAmici.set(chiaveGiocatore(giocoAmici, id), g);
        }
        if (g.socket && g.socket !== socket) {
          g.socket.giocatoreId = null;
          try { g.socket.close(); } catch (e) { /* gia' chiusa */ }
        }
        g.segretoHash = hashToken(segreto);
        g.nome = String(messaggio.nome || "").slice(0, 14);
        g.avatar = Math.min(49, Math.max(-1,
          parseInt(messaggio.avatar, 10) || 0));
        g.amici = new Set(idsAmiciValidi(messaggio.amici, id,
          giocoAmici));
        g.socket = socket;
        socket.giocatoreId = id;
        socket.giocoAmici = giocoAmici;
        invia(socket, {
          tipo: "registrato",
          id,
          richieste: [...g.richieste].map(
            (da) => profiloPubblico(giocoAmici, da)),
          amici: statoAmiciDi(giocoAmici, g),
        });
        avvisaPresenza(giocoAmici, id);
        return;
      }
      const mioId = socket.giocatoreId;
      const io = mioId ? giocatoriAmici.get(
        chiaveGiocatore(giocoAmici, mioId)) : null;
      if (!io || io.socket !== socket
          || socket.giocoAmici !== giocoAmici) {
        invia(socket, { tipo: "errore_id" });
        return;
      }
      if (messaggio.tipo === "aggiorna_amici") {
        io.amici = new Set(idsAmiciValidi(messaggio.amici, mioId,
          giocoAmici));
        invia(socket, { tipo: "amici_stato",
          amici: statoAmiciDi(giocoAmici, io) });
        return;
      }
      const altroId = String(messaggio.a || "").toUpperCase().trim();
      if (!idAmicoValido(altroId, giocoAmici) || altroId === mioId) {
        invia(socket, { tipo: "errore_amico" });
        return;
      }
      if (messaggio.tipo === "richiesta_amico") {
        let altro = giocatoriAmici.get(chiaveGiocatore(giocoAmici, altroId));
        if (!altro) {
          // ID non ancora visto: la richiesta aspetta in memoria
          // finche' quel telefono si registra (o il server riavvia).
          altro = { segretoHash: null, nome: "", avatar: -1,
            socket: null, amici: new Set(), richieste: new Set() };
          giocatoriAmici.set(chiaveGiocatore(giocoAmici, altroId),
            altro);
        }
        if (io.amici.has(altroId) && altro.amici.has(mioId)) {
          invia(socket, { tipo: "amicizia_accettata",
            amico: profiloPubblico(giocoAmici, altroId) });
          return;
        }
        altro.richieste.add(mioId);
        if (altro.socket) {
          invia(altro.socket, { tipo: "richiesta_amico",
            da: profiloPubblico(giocoAmici, mioId) });
        }
        invia(socket, { tipo: "richiesta_inviata", a: altroId,
          online: Boolean(altro.socket) });
        return;
      }
      if (messaggio.tipo === "risposta_amico") {
        io.richieste.delete(altroId);
        const altro = giocatoriAmici.get(chiaveGiocatore(giocoAmici, altroId));
        if (messaggio.accetta) {
          io.amici.add(altroId);
          if (altro) {
            altro.amici.add(mioId);
            altro.richieste.delete(mioId);
            if (altro.socket) {
              invia(altro.socket, { tipo: "amicizia_accettata",
                amico: profiloPubblico(giocoAmici, mioId) });
            }
          }
          invia(socket, { tipo: "amicizia_accettata",
            amico: profiloPubblico(giocoAmici, altroId) });
        } else if (altro && altro.socket) {
          invia(altro.socket, { tipo: "richiesta_rifiutata", da: mioId });
        }
        return;
      }
      if (messaggio.tipo === "rimuovi_amico") {
        io.amici.delete(altroId);
        const altro = giocatoriAmici.get(chiaveGiocatore(giocoAmici, altroId));
        if (altro) {
          altro.amici.delete(mioId);
          altro.richieste.delete(mioId);
          if (altro.socket) {
            invia(altro.socket, { tipo: "amico_rimosso", id: mioId });
          }
        }
        invia(socket, { tipo: "amici_stato",
          amici: statoAmiciDi(giocoAmici, io) });
        return;
      }
      if (messaggio.tipo === "invito_partita") {
        const codice = String(messaggio.codice || "")
          .toUpperCase().trim();
        const stanza = stanze.get(codice);
        const altro = giocatoriAmici.get(chiaveGiocatore(giocoAmici, altroId));
        // Invita solo chi e' davvero in quella stanza aperta.
        const sonoInStanza = stanza && stanza.gioco === giocoAmici
          && !stanza.iniziata
          && stanza.posti.some((p) => p.giocatoreId === mioId && p.socket);
        if (!sonoInStanza || !altro || !altro.socket) {
          invia(socket, { tipo: "invito_non_consegnato", a: altroId });
          return;
        }
        invia(altro.socket, { tipo: "invito_partita", codice,
          da: profiloPubblico(giocoAmici, mioId) });
        invia(socket, { tipo: "invito_inviato", a: altroId });
        return;
      }
      return;
    }

    if (messaggio.tipo === "crea_stanza") {
      const codice = nuovoCodice();
      socket.gioco = giocoDi(messaggio);
      const stanza = nuovaStanza(socket.gioco, maxDi(messaggio), false);
      stanze.set(codice, stanza);
      invia(socket, { tipo: "stanza_creata", codice,
        casuale: false });
      entraInStanza(socket, codice, stanza, messaggio.giocatore_id);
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
      if (stanza.iniziata || collegati(stanza).length >= stanza.max) {
        invia(socket, { tipo: "errore", testo: "Stanza gia piena." });
        return;
      }
      if (idAmicoValido(messaggio.giocatore_id, stanza.gioco)
          && stanza.posti.some((p) =>
            p.giocatoreId === messaggio.giocatore_id && p.socket)) {
        invia(socket, { tipo: "errore", testo: "Gia in stanza." });
        return;
      }
      console.log("Giocatore entrato nella stanza:", codice);
      entraInStanza(socket, codice, stanza, messaggio.giocatore_id);
    } else if (messaggio.tipo === "cerca_partita") {
      socket.gioco = giocoDi(messaggio);
      const max = maxDi(messaggio);
      if (max > 2) {
        // Casuale fino a 4: si riempie prima la stanza in attesa.
        let codiceTrovato = null;
        let stanzaTrovata = null;
        for (const [codice, stanza] of stanze) {
          if (stanza.gioco === socket.gioco && stanza.casuale
              && !stanza.iniziata && collegati(stanza).length < stanza.max) {
            codiceTrovato = codice;
            stanzaTrovata = stanza;
            break;
          }
        }
        if (!stanzaTrovata) {
          codiceTrovato = nuovoCodice();
          stanzaTrovata = nuovaStanza(socket.gioco, max, true);
          stanze.set(codiceTrovato, stanzaTrovata);
          console.log("Stanza casuale creata:", codiceTrovato,
            "gioco:", socket.gioco, "max:", max);
        }
        entraInStanza(socket, codiceTrovato, stanzaTrovata,
          messaggio.giocatore_id);
        return;
      }
      const coda = codeCasuali.get(socket.gioco) || [];
      const altro = coda.find((s2) => s2 !== socket && s2.readyState === s2.OPEN);
      if (altro) {
        coda.splice(coda.indexOf(altro), 1);
        codeCasuali.set(socket.gioco, coda);
        const codice = nuovoCodice();
        const stanza = nuovaStanza(socket.gioco, 2, true);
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
      else {
        stanza.pronti.delete(socket);
        stanza.sceltaIa = false; // conferma ritirata: votazione annullata
        stanza.votiIa.clear();
        if (stanza.timerVotoIa) clearTimeout(stanza.timerVotoIa);
      }
      mandaAggiornamento(socket.codiceStanza, stanza);
      controllaPartenza(socket.codiceStanza, stanza);
    } else if (messaggio.tipo === "voto_ia") {
      const stanza = stanze.get(socket.codiceStanza);
      if (!stanza || stanza.iniziata || !stanza.sceltaIa) return;
      if (indiceDiSocket(stanza, socket) === -1) return;
      if (stanza.votiIa.has(socket)) return; // un voto a testa
      stanza.votiIa.set(socket, Boolean(messaggio.aggiungi));
      const n = collegati(stanza).length;
      const votiIa = [...stanza.votiIa.values()]
        .filter(Boolean).length;
      const soglia = Math.ceil(n / 2); // 50% basta: 2->1, 3->2
      if (votiIa >= soglia) {
        faiPartire(socket.codiceStanza, stanza, true);
      } else if (stanza.votiIa.size >= n) {
        faiPartire(socket.codiceStanza, stanza, false);
      } else {
        mandaATutti(stanza, { tipo: "scelta_ia",
          codice: socket.codiceStanza, umani: n,
          voti_ia: votiIa,
          secondi: Math.max(0, Math.round(
            (stanza.scadenzaVotoIa - Date.now()) / 1000)) });
      }
    } else if (messaggio.tipo === "annulla_ricerca") {
      for (const coda of codeCasuali.values()) {
        const indice = coda.indexOf(socket);
        if (indice !== -1) coda.splice(indice, 1);
      }
    } else if (messaggio.tipo === "rientra_partita") {
      // Rientro giochi completi: posto riservato + token segreto.
      const codice = String(messaggio.codice || "").toUpperCase().trim();
      const stanza = stanze.get(codice);
      const indice = parseInt(messaggio.indice, 10);
      if (!stanza || !giocoCompleto(stanza.gioco)
          || giocoDi(messaggio) !== stanza.gioco
          || !stanza.iniziata || stanza.finita
          || !Number.isFinite(indice) || indice < 0
          || indice >= stanza.posti.length
          || !tokenValido(stanza.posti[indice], messaggio.token)) {
        invia(socket, { tipo: "partita_non_disponibile" });
        return;
      }
      const posto = stanza.posti[indice];
      if (posto.socket && posto.socket !== socket) {
        posto.socket.codiceStanza = null; // vecchia connessione: ignorala
        try { posto.socket.close(); } catch (e) { /* gia' chiusa */ }
      }
      posto.socket = socket;
      socket.codiceStanza = codice;
      socket.gioco = stanza.gioco;
      programmaPulizia(codice, stanza, PULIZIA_PARTITA_MS);
      invia(socket, {
        tipo: "rientro_accettato",
        codice,
        giocatori: stanza.nGiocatori,
        tuo_indice: indice,
        casuale: Boolean(stanza.casuale),
        pausa: pausaPubblica(stanza),
      });
      mandaATutti(stanza, { tipo: "giocatore_rientrato", indice }, indice);
      // Stato aggiornato: lo manda un client collegato (ospite);
      // se non c'e' nessuno, vale l'ultimo snapshot salvato.
      const altriCollegati = stanza.posti.some((p, i) =>
        i !== indice && p.socket && !p.abbandonato);
      if (altriCollegati) {
        mandaATutti(stanza, { tipo: "richiesta_snapshot", per_indice: indice }, indice);
      } else if (stanza.snapshot) {
        invia(socket, {
          tipo: "snapshot_partita",
          stato: snapshotPer(stanza.snapshot.stato, indice),
          contatore: stanza.snapshot.contatore,
        });
      } else {
        invia(socket, { tipo: "partita_non_disponibile" });
      }
      console.log("Giocatore", indice, "rientrato nella stanza:", codice);
    } else if (messaggio.tipo === "pausa_online") {
      const stanza = stanze.get(socket.codiceStanza);
      if (!stanza || !giocoCompleto(stanza.gioco) || !stanza.iniziata
          || stanza.finita) return;
      const indice = indiceDiSocket(stanza, socket);
      if (indice === -1 || stanza.posti[indice].abbandonato) return;
      if (stanza.pausa) {
        // Una pausa alla volta: il conto non si riavvia ne' si somma.
        invia(socket, {
          tipo: "pausa_online",
          indice: stanza.pausa.indice,
          secondi: pausaPubblica(stanza).secondi_rimasti,
        });
        return;
      }
      const codice = socket.codiceStanza;
      stanza.pausa = {
        indice,
        scadenza: Date.now() + TEMPO_PAUSA_ONLINE_MS,
        timer: setTimeout(() => terminaPausa(codice, stanza, true),
          TEMPO_PAUSA_ONLINE_MS),
      };
      if (stanza.pausa.timer.unref) stanza.pausa.timer.unref();
      mandaATutti(stanza, {
        tipo: "pausa_online", indice, secondi: TEMPO_PAUSA_ONLINE_MS / 1000,
      });
      console.log("Pausa online, stanza:", codice, "giocatore:", indice);
    } else if (messaggio.tipo === "ripresa_online") {
      const stanza = stanze.get(socket.codiceStanza);
      if (!stanza || !stanza.pausa) return;
      const indice = indiceDiSocket(stanza, socket);
      if (indice !== stanza.pausa.indice) return; // riprende solo chi ha pausato
      terminaPausa(socket.codiceStanza, stanza, false);
    } else if (messaggio.tipo === "abbandona_partita") {
      const stanza = stanze.get(socket.codiceStanza);
      if (!stanza || !giocoCompleto(stanza.gioco) || !stanza.iniziata) return;
      const indice = indiceDiSocket(stanza, socket);
      if (indice === -1) return;
      const posto = stanza.posti[indice];
      posto.abbandonato = true;
      posto.tokenHash = null; // niente rientro per chi abbandona
      mandaATutti(stanza, { tipo: "giocatore_abbandonato", indice }, indice);
      if (stanza.pausa && stanza.pausa.indice === indice) {
        terminaPausa(socket.codiceStanza, stanza, false);
      }
      console.log("Giocatore", indice, "ha abbandonato, stanza:",
        socket.codiceStanza);
      if (stanza.posti.every((p) => p.abbandonato)) {
        chiudiStanza(socket.codiceStanza, stanza);
      }
    } else if (messaggio.tipo === "partita_finita") {
      const stanza = stanze.get(socket.codiceStanza);
      if (!stanza || !giocoCompleto(stanza.gioco) || !stanza.iniziata) return;
      const indiceFinita = indiceDiSocket(stanza, socket);
      if (indiceFinita === -1 || stanza.posti[indiceFinita].abbandonato) return;
      stanza.finita = true;
      if (stanza.pausa && stanza.pausa.timer) clearTimeout(stanza.pausa.timer);
      stanza.pausa = null;
      programmaPulizia(socket.codiceStanza, stanza, PULIZIA_FINITA_MS);
      console.log("Partita finita, stanza:", socket.codiceStanza);
    } else if (messaggio.tipo === "salva_snapshot") {
      const stanza = stanze.get(socket.codiceStanza);
      if (!stanza || !giocoCompleto(stanza.gioco) || !stanza.iniziata
          || stanza.finita) return;
      const indice = indiceDiSocket(stanza, socket);
      if (indice === -1 || stanza.posti[indice].abbandonato) return;
      const contatore = parseInt(messaggio.contatore, 10) || 0;
      if (contatore < 0 || contatore > 100000) return;
      if (!stanza.snapshot || contatore >= stanza.snapshot.contatore) {
        stanza.snapshot = { stato: messaggio.stato, contatore };
      }
    } else if (messaggio.tipo === "invia_snapshot") {
      const stanza = stanze.get(socket.codiceStanza);
      if (!stanza || !giocoCompleto(stanza.gioco) || !stanza.iniziata
          || stanza.finita) return;
      const mittenteSnap = indiceDiSocket(stanza, socket);
      if (mittenteSnap === -1 || stanza.posti[mittenteSnap].abbandonato) return;
      const destinatario = parseInt(messaggio.destinatario, 10);
      if (!Number.isFinite(destinatario) || destinatario < 0
          || destinatario >= stanza.posti.length) return;
      const contatore = parseInt(messaggio.contatore, 10) || 0;
      if (contatore < 0 || contatore > 100000) return;
      if (!stanza.snapshot || contatore >= stanza.snapshot.contatore) {
        stanza.snapshot = { stato: messaggio.stato, contatore };
      }
      invia(stanza.posti[destinatario].socket, {
        tipo: "snapshot_partita",
        stato: snapshotPer(messaggio.stato, destinatario),
        contatore,
      });
    } else if (messaggio.tipo === "richiedi_snapshot_salvato") {
      const stanza = stanze.get(socket.codiceStanza);
      if (!stanza || !giocoCompleto(stanza.gioco) || !stanza.iniziata
          || stanza.finita) {
        invia(socket, { tipo: "partita_non_disponibile" });
        return;
      }
      const indice = indiceDiSocket(stanza, socket);
      if (indice === -1 || stanza.posti[indice].abbandonato
          || !stanza.snapshot) {
        invia(socket, { tipo: "partita_non_disponibile" });
        return;
      }
      invia(socket, {
        tipo: "snapshot_partita",
        stato: snapshotPer(stanza.snapshot.stato, indice),
        contatore: stanza.snapshot.contatore,
      });
    } else if (messaggio.tipo === "messaggio") {
      const stanza = stanze.get(socket.codiceStanza);
      if (!stanza) return;
      const mittente = indiceDiSocket(stanza, socket);
      if (stanza.iniziata && mittente !== -1
          && stanza.posti[mittente].abbandonato) return;
      const dati = messaggio.dati || {};
      if (dati.tipo === "nome" && mittente !== -1) {
        stanza.posti[mittente].nome = String(dati.nome || "").slice(0, 14);
      }
      const destinatario = parseInt(messaggio.destinatario, 10);
      stanza.posti.forEach((posto, indice) => {
        if (!posto.socket || posto.socket === socket) return;
        if (Number.isFinite(destinatario) && indice !== destinatario) return;
        invia(posto.socket, { tipo: "messaggio", dati });
      });
    }
  });

  socket.on("close", () => {
    if (socket.giocatoreId && socket.giocoAmici) {
      const g = giocatoriAmici.get(
        chiaveGiocatore(socket.giocoAmici, socket.giocatoreId));
      if (g && g.socket === socket) {
        g.socket = null;
        avvisaPresenza(socket.giocoAmici, socket.giocatoreId);
      }
      socket.giocatoreId = null;
      socket.giocoAmici = null;
    }
    for (const coda of codeCasuali.values()) {
      const indice = coda.indexOf(socket);
      if (indice !== -1) coda.splice(indice, 1);
    }
    const codice = socket.codiceStanza;
    const stanza = stanze.get(codice);
    if (stanza) {
      const indice = indiceDiSocket(stanza, socket);
      if (!stanza.iniziata) {
        // Uscito dalla lobby: si toglie, conferme azzerate, gli
        // altri ricevono la stanza aggiornata coi nuovi indici.
        if (indice !== -1) stanza.posti.splice(indice, 1);
        stanza.pronti.clear();
        stanza.sceltaIa = false; // uscito qualcuno: votazione annullata
        stanza.votiIa.clear();
        if (stanza.timerVotoIa) clearTimeout(stanza.timerVotoIa);
        if (stanza.posti.length === 0) {
          chiudiStanza(codice, stanza);
          console.log("Stanza vuota chiusa:", codice);
        } else {
          mandaAggiornamento(codice, stanza);
        }
      } else if (stanza.max <= 2) {
        // Naval / Puntini: come prima, la stanza si chiude.
        mandaATutti(stanza, { tipo: "avversario_uscito" });
        chiudiStanza(codice, stanza);
        console.log("Stanza chiusa:", codice);
      } else if (indice !== -1) {
        // Giochi completi: posto riservato. Se ha abbandonato lo
        // sanno
        // gia' tutti; altrimenti e' una disconnessione e puo'
        // rientrare col suo token. La stanza resta anche in 2.
        const posto = stanza.posti[indice];
        posto.socket = null;
        stanza.pronti.delete(socket);
        if (!posto.abbandonato && !stanza.finita) {
          mandaATutti(stanza, { tipo: "giocatore_disconnesso", indice }, indice);
          console.log("Giocatore", indice, "disconnesso, stanza:", codice);
        }
        if (stanza.posti.every((p) => p.abbandonato)) {
          chiudiStanza(codice, stanza);
        } else if (!stanza.finita) {
          programmaPulizia(codice, stanza, PULIZIA_PARTITA_MS);
        }
      }
    }
    console.log("Giocatore disconnesso.");
  });
});

console.log("Server condiviso (WebSocket + /segnala-problema) in ascolto sulla porta", PORTA);
