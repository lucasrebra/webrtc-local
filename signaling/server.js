const http = require("http");
const path = require("path");
const fs = require("fs");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;
const PUBLIC_DIR = path.join(__dirname, "public");

const server = http.createServer((req, res) => {
  const urlPath = req.url === "/" ? "/index.html" : req.url;
  const filePath = path.join(PUBLIC_DIR, urlPath);

  fs.readFile(filePath, (err, data) => {
    if (err) { res.writeHead(404); return res.end("Not found"); }
    const ext = path.extname(filePath).toLowerCase();
    const ct = ext === ".html" ? "text/html" : ext === ".js" ? "application/javascript" : "text/plain";
    res.writeHead(200, { "Content-Type": ct });
    res.end(data);
  });
});

const wss = new WebSocket.Server({ server });

// roomId -> { worker: ws|null, browsers: Set<ws> }
const rooms = new Map();

function getRoom(roomId) {
  if (!rooms.has(roomId)) rooms.set(roomId, { worker: null, browsers: new Set() });
  return rooms.get(roomId);
}

function safeSend(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
}

wss.on("connection", (ws) => {
  ws.roomId = null;
  ws.role = null;

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    if (msg.type === "join") {
      ws.roomId = String(msg.roomId || "default");
      ws.role = msg.role === "worker" ? "worker" : "browser";

      const room = getRoom(ws.roomId);

      if (ws.role === "worker") {
        // Reemplaza worker anterior si existiera
        if (room.worker && room.worker !== ws) {
          safeSend(room.worker, { type: "replaced" });
          room.worker.close();
        }
        room.worker = ws;
        safeSend(ws, { type: "joined", role: "worker", roomId: ws.roomId });
        // Notifica a browsers que hay worker listo
        for (const b of room.browsers) safeSend(b, { type: "worker-ready" });
      } else {
        room.browsers.add(ws);
        safeSend(ws, { type: "joined", role: "browser", roomId: ws.roomId, workerReady: !!room.worker });
      }
      return;
    }

    // Relay signaling messages within room:
    // browser -> worker : offer/ice
    // worker  -> browser: answer/ice
    if (["offer", "answer", "ice"].includes(msg.type)) {
      if (!ws.roomId || !ws.role) return;
      const room = getRoom(ws.roomId);

      if (ws.role === "browser") {
        if (!room.worker) return safeSend(ws, { type: "error", message: "No worker in room" });
        safeSend(room.worker, msg);
      } else {
        // from worker to all browsers in the room (mínimo: 1 browser)
        for (const b of room.browsers) safeSend(b, msg);
      }
      return;
    }
  });

  ws.on("close", () => {
    if (!ws.roomId || !ws.role) return;
    const room = getRoom(ws.roomId);

    if (ws.role === "worker" && room.worker === ws) {
      room.worker = null;
      for (const b of room.browsers) safeSend(b, { type: "worker-left" });
    }
    if (ws.role === "browser") room.browsers.delete(ws);

    // limpia rooms vacías
    if (!room.worker && room.browsers.size === 0) rooms.delete(ws.roomId);
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Signaling server on http://0.0.0.0:${PORT}`);
});
