// Einfache WSS <-> MQTT(1883) Bridge mit JSON-Protokoll.
// Sicherheit: App-Token prüfen; keine Passwörter loggen; pro WS-Session eigene MQTT-Session.
// Läuft hinter Render/TLS. WebSocket-Pfad: /ws

import http from "http";
import { WebSocketServer } from "ws";
import mqtt from "mqtt";

// ---- Konfiguration über Umgebungsvariablen (auf Render setzen) ----
const {
  PORT = 8080,          // Render setzt $PORT automatisch
  APP_TOKEN,            // geheimer App-Token (Pflicht)
  MQTT_HOST,            // z.B. "185.201.145.144"
  MQTT_PORT = "1883"    // meist "1883"
} = process.env;

if (!APP_TOKEN || !MQTT_HOST) {
  console.error("Fehlende Env-Variablen: APP_TOKEN und MQTT_HOST sind erforderlich.");
  process.exit(1);
}

const server = http.createServer((req, res) => {
  res.writeHead(200);
  res.end("MQTT WSS Bridge läuft.\n");
});

// WS-Server unter /ws, TLS wird bei Render davor terminiert -> wss://<service>.onrender.com/ws
const wss = new WebSocketServer({ server, path: "/ws" });

// kleines Helper-Log ohne sensible Daten
const log = (...args) => console.log(new Date().toISOString(), ...args);

wss.on("connection", (ws, req) => {
  let mqttClient = null;
  let authed = false;
  let alive = true;

  ws.on("pong", () => { alive = true; });

  const closeAll = (code = 1000, reason = "bye") => {
    try { ws.close(code, reason); } catch {}
    try { mqttClient?.end(true); } catch {}
  };

  // Heartbeat (optional)
  const pingIv = setInterval(() => {
    if (!alive) return closeAll(4000, "heartbeat-timeout");
    alive = false;
    try { ws.ping(); } catch {}
  }, 30000);

  ws.on("error", () => closeAll(1011, "ws-error"));
  ws.on("close", () => {
    clearInterval(pingIv);
    try { mqttClient?.end(true); } catch {}
  });

  ws.on("message", async (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    // 1) Auth vom Client (einmalig)
    if (!authed) {
      if (msg?.action !== "auth" || msg?.appToken !== APP_TOKEN) {
        ws.send(JSON.stringify({ type: "error", error: "unauthorized" }));
        return closeAll(4001, "unauthorized");
      }
      const { username, password, clientId } = msg || {};
      if (!username || !password) {
        ws.send(JSON.stringify({ type: "error", error: "missing mqtt credentials" }));
        return closeAll(4002, "missing-credentials");
      }

      // MQTT verbinden (direkt zum bestehenden Broker; keine Server-Änderungen nötig)
      // mqtt v5 lib akzeptiert URL-Form gut:
      const url = `mqtt://${MQTT_HOST}:${MQTT_PORT}`;
      mqttClient = mqtt.connect(url, {
        username,
        password,
        clientId: clientId || `bridge_${Math.random().toString(16).slice(2)}`,
        keepalive: 30,
        reconnectPeriod: 0, // kein Auto-Reconnect in der Bridge (WS steuert Lebensdauer)
        clean: true
      });

      mqttClient.on("connect", () => {
        authed = true;
        ws.send(JSON.stringify({ type: "ready" }));
      });

      mqttClient.on("error", (err) => {
        ws.send(JSON.stringify({ type: "error", error: String(err?.message || err) }));
        return closeAll(4003, "mqtt-error");
      });

      mqttClient.on("end", () => {
        // MQTT-Seite beendet -> WS schließen
        closeAll(1000, "mqtt-end");
      });

      mqttClient.on("message", (topic, payload) => {
        // Payload als String weiterreichen (Client kann JSON parsen)
        ws.send(JSON.stringify({
          type: "mqtt_message",
          topic,
          payload: payload.toString()
        }));
      });

      return; // Warten, bis "ready" gesendet wurde
    }

    // 2) Nach Auth: Subscribe/Unsubscribe/Publish
    if (msg?.action === "subscribe" && typeof msg.topic === "string") {
      mqttClient.subscribe(msg.topic, { qos: 1 }, (err) => {
        ws.send(JSON.stringify(
          err ? { type: "error", error: "subscribe failed", topic: msg.topic }
              : { type: "subscribed", topic: msg.topic }
        ));
      });
      return;
    }

    if (msg?.action === "unsubscribe" && typeof msg.topic === "string") {
      mqttClient.unsubscribe(msg.topic, (err) => {
        ws.send(JSON.stringify(
          err ? { type: "error", error: "unsubscribe failed", topic: msg.topic }
              : { type: "unsubscribed", topic: msg.topic }
        ));
      });
      return;
    }

    if (msg?.action === "publish" && typeof msg.topic === "string") {
      const payload = typeof msg.payload === "string" ? msg.payload : JSON.stringify(msg.payload ?? {});
      const opts = { qos: msg.qos ?? 0, retain: !!msg.retain };
      mqttClient.publish(msg.topic, payload, opts, (err) => {
        ws.send(JSON.stringify(
          err ? { type: "error", error: "publish failed", topic: msg.topic }
              : { type: "published", topic: msg.topic }
        ));
      });
      return;
    }

    if (msg?.action === "ping") {
      ws.send(JSON.stringify({ type: "pong" }));
      return;
    }

    // Unbekannte Aktion ignorieren
  });
});

server.listen(PORT, () => {
  console.log(`WS Bridge lauscht auf :${PORT} (Render übernimmt TLS)`);
});
