// Vermittlungs-Server für "Meme Bar".
//
// Aufgabe: Räume mit kurzem Code verwalten und Nachrichten zwischen den
// Spielern eines Raums weiterleiten. Der Server kennt die Spielregeln nicht –
// gerechnet wird weiter beim Host. So braucht niemand eine Portfreigabe.
//
// Protokoll (WebSocket):
//   Text (JSON) für Verwaltung:
//     Spiel -> Server: {"t":"erstellen"}                     Host will einen Raum
//                      {"t":"beitreten","code":"MOKA-38","id":12345}
//                      {"t":"rauswerfen","id":12345}          (nur Host)
//     Server -> Spiel: {"t":"raum","code":"MOKA-38"}          an den Host
//                      {"t":"beigetreten","id":12345}         an den Gast
//                      {"t":"peer_da","id":12345}             an den Host
//                      {"t":"peer_weg","id":12345}            an den Host
//                      {"t":"fehler","text":"..."}
//   Binär für Spieldaten: 4 Byte Empfänger-ID (little endian) + Daten.
//     Der Server ersetzt die 4 Byte durch die Absender-ID und leitet weiter.
//     Gäste dürfen nur an den Host (ID 1) schicken, der Host an jeden Gast.

const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const MAX_RAEUME = 1000;
const MAX_SPIELER = 4;
const MAX_NACHRICHT = 1024 * 1024; // 1 MB

// code -> { host: ws, gaeste: Map(id -> ws), erstellt: Zeit }
const raeume = new Map();

const KONSONANTEN = "BDFGKLMNPRSTVZ";
const VOKALE = "AEIOU";

function neuerCode() {
  for (let versuch = 0; versuch < 100; versuch++) {
    const z = (s) => s[Math.floor(Math.random() * s.length)];
    const code = z(KONSONANTEN) + z(VOKALE) + z(KONSONANTEN) + z(VOKALE) + "-" +
      String(10 + Math.floor(Math.random() * 90));
    if (!raeume.has(code)) return code;
  }
  return null;
}

// Eingaben wie "moka38", "Moka 38" oder "MOKA-38" -> "MOKA-38"
function codeSaeubern(text) {
  const s = String(text || "").toUpperCase().replace(/[^A-Z0-9]/g, "");
  return s.length === 6 ? s.slice(0, 4) + "-" + s.slice(4) : s;
}

function sende(ws, objekt) {
  if (ws && ws.readyState === ws.OPEN) ws.send(JSON.stringify(objekt));
}

function raumSchliessen(code) {
  const raum = raeume.get(code);
  if (!raum) return;
  raeume.delete(code);
  for (const g of raum.gaeste.values()) g.close(4000, "Der Host hat das Spiel verlassen.");
}

// HTTP-Antwort, damit Render (und du im Browser) sehen kann, dass der Server läuft
const httpServer = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end(`Meme-Bar-Server läuft. Offene Räume: ${raeume.size}\n`);
});

const wss = new WebSocketServer({ server: httpServer, maxPayload: MAX_NACHRICHT });

wss.on("connection", (ws) => {
  ws.raum = null; // Code des Raums
  ws.id = 0; // 1 = Host, sonst Gast-ID
  ws.lebt = true;
  ws.on("pong", () => (ws.lebt = true));

  ws.on("message", (daten, istBinaer) => {
    if (!istBinaer) {
      let n;
      try {
        n = JSON.parse(daten.toString());
      } catch {
        return;
      }
      verwaltung(ws, n);
      return;
    }
    // Spieldaten weiterleiten
    const raum = ws.raum && raeume.get(ws.raum);
    if (!raum || daten.length < 4) return;
    const ziel = daten.readInt32LE(0);
    const empfaenger = ws.id === 1 ? raum.gaeste.get(ziel) : (ziel === 1 ? raum.host : null);
    if (!empfaenger || empfaenger.readyState !== empfaenger.OPEN) return;
    const weiter = Buffer.from(daten);
    weiter.writeInt32LE(ws.id, 0);
    empfaenger.send(weiter, { binary: true });
  });

  ws.on("close", () => {
    const raum = ws.raum && raeume.get(ws.raum);
    if (!raum) return;
    if (ws.id === 1) {
      raumSchliessen(ws.raum);
    } else if (raum.gaeste.get(ws.id) === ws) {
      raum.gaeste.delete(ws.id);
      sende(raum.host, { t: "peer_weg", id: ws.id });
    }
  });
});

function verwaltung(ws, n) {
  if (n.t === "erstellen" && !ws.raum) {
    if (raeume.size >= MAX_RAEUME) return sende(ws, { t: "fehler", text: "Der Server ist gerade voll. Bitte später nochmal." });
    const code = neuerCode();
    if (!code) return sende(ws, { t: "fehler", text: "Kein freier Code gefunden." });
    raeume.set(code, { host: ws, gaeste: new Map(), erstellt: Date.now() });
    ws.raum = code;
    ws.id = 1;
    sende(ws, { t: "raum", code });
    console.log(`Raum ${code} erstellt (${raeume.size} offen)`);
  } else if (n.t === "beitreten" && !ws.raum) {
    const code = codeSaeubern(n.code);
    const raum = raeume.get(code);
    const id = Number(n.id);
    if (!raum) return sende(ws, { t: "fehler", text: "Diesen Raum gibt es nicht – bitte den Code prüfen." });
    if (raum.gaeste.size >= MAX_SPIELER - 1) return sende(ws, { t: "fehler", text: "Der Tisch ist schon voll." });
    if (!Number.isInteger(id) || id < 2 || id > 2147483647 || raum.gaeste.has(id)) {
      return sende(ws, { t: "fehler", text: "Ungültige Spieler-ID." });
    }
    raum.gaeste.set(id, ws);
    ws.raum = code;
    ws.id = id;
    sende(ws, { t: "beigetreten", id });
    sende(raum.host, { t: "peer_da", id });
  } else if (n.t === "rauswerfen" && ws.id === 1) {
    const raum = raeume.get(ws.raum);
    const gast = raum && raum.gaeste.get(Number(n.id));
    if (gast) gast.close(4001, "Vom Host entfernt.");
  }
}

// Alle 25 Sekunden anpingen: tote Verbindungen schließen, Verbindung wach halten
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.lebt) {
      ws.terminate();
      continue;
    }
    ws.lebt = false;
    ws.ping();
  }
}, 25000);

httpServer.listen(PORT, () => console.log(`Meme-Bar-Server hört auf Port ${PORT}`));
