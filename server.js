const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = process.env.PORT || 8080;
// code -> { hostType: "ws"|"http", hostWs, hostQueue: [], guestType: "ws"|"http"|null, guestWs, guestQueue: [], lastSeen: number }
const rooms = new Map();

function generateCode() {
  for (let i = 0; i < 100; i++) {
    const code = String(Math.floor(1000 + Math.random() * 9000));
    if (!rooms.has(code)) return code;
  }
  return String(Date.now()).slice(-4);
}

function pushToPeer(room, fromRole, payloadObj) {
  const targetRole = fromRole === "host" ? "guest" : "host";
  if (targetRole === "host") {
    if (room.hostType === "ws" && room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
      room.hostWs.send(JSON.stringify(payloadObj));
    } else if (room.hostType === "http") {
      room.hostQueue.push(payloadObj);
    }
  } else {
    if (room.guestType === "ws" && room.guestWs && room.guestWs.readyState === WebSocket.OPEN) {
      room.guestWs.send(JSON.stringify(payloadObj));
    } else if (room.guestType === "http") {
      room.guestQueue.push(payloadObj);
    }
  }
}

const server = http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
  if (req.method === "OPTIONS") {
    res.writeHead(204);
    res.end();
    return;
  }

  const url = new URL(req.url, `http://${req.headers.host}`);

  if (url.pathname === "/http/create") {
    const code = generateCode();
    rooms.set(code, {
      hostType: "http",
      hostWs: null,
      hostQueue: [],
      guestType: null,
      guestWs: null,
      guestQueue: [],
      lastSeen: Date.now(),
    });
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, code }));
    return;
  }

  if (url.pathname === "/http/join") {
    const code = (url.searchParams.get("code") || "").trim();
    const room = rooms.get(code);
    if (!room) {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: false, msg: "Room not found" }));
      return;
    }
    if (room.guestType) {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: false, msg: "Room is full" }));
      return;
    }
    room.guestType = "http";
    room.lastSeen = Date.now();
    pushToPeer(room, "guest", { t: "peer_joined" });
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, code }));
    return;
  }

  if (url.pathname === "/http/sync" && req.method === "POST") {
    const code = (url.searchParams.get("code") || "").trim();
    const role = url.searchParams.get("role") || "host";
    const room = rooms.get(code);
    if (!room) {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: false, msg: "Room closed" }));
      return;
    }
    room.lastSeen = Date.now();
    let body = "";
    req.on("data", (chunk) => (body += chunk));
    req.on("end", () => {
      try {
        const parsed = body ? JSON.parse(body) : {};
        const outMsgs = Array.isArray(parsed.msgs) ? parsed.msgs : [];
        for (const m of outMsgs) {
          pushToPeer(room, role, m);
        }
      } catch (_) {}
      const inbox = role === "host" ? room.hostQueue.splice(0) : room.guestQueue.splice(0);
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, msgs: inbox }));
    });
    return;
  }

  if (url.pathname === "/http/leave") {
    const code = (url.searchParams.get("code") || "").trim();
    const role = url.searchParams.get("role") || "host";
    const room = rooms.get(code);
    if (room) {
      pushToPeer(room, role, { t: "peer_left" });
      rooms.delete(code);
    }
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true }));
    return;
  }

  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end(`Marmeladki Relay OK | Active rooms: ${rooms.size}`);
});

const wss = new WebSocketServer({ server });

wss.on("connection", (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const role = url.searchParams.get("role");
  const codeParam = (url.searchParams.get("code") || "").trim();
  ws.roomCode = null;
  ws.role = role;

  if (role === "host") {
    const code = generateCode();
    rooms.set(code, {
      hostType: "ws",
      hostWs: ws,
      hostQueue: [],
      guestType: null,
      guestWs: null,
      guestQueue: [],
      lastSeen: Date.now(),
    });
    ws.roomCode = code;
    ws.send(JSON.stringify({ t: "room_code", code }));
  } else if (role === "guest") {
    const room = rooms.get(codeParam);
    if (!room) {
      ws.send(JSON.stringify({ t: "error", msg: "Room not found" }));
      ws.close(4004, "Room not found");
      return;
    }
    if (room.guestType) {
      ws.send(JSON.stringify({ t: "error", msg: "Room is full" }));
      ws.close(4003, "Room is full");
      return;
    }
    room.guestType = "ws";
    room.guestWs = ws;
    room.lastSeen = Date.now();
    ws.roomCode = codeParam;
    ws.send(JSON.stringify({ t: "joined", code: codeParam }));
    pushToPeer(room, "guest", { t: "peer_joined" });
  } else {
    ws.close(4000, "Invalid role");
    return;
  }

  ws.on("message", (data, isBinary) => {
    const room = rooms.get(ws.roomCode);
    if (!room) return;
    room.lastSeen = Date.now();
    if (!isBinary) {
      const txt = data.toString("utf8");
      if (txt.includes('"ping"')) {
        ws.send('{"t":"pong"}');
        return;
      }
      try {
        pushToPeer(room, ws.role, JSON.parse(txt));
      } catch (_) {}
      return;
    }
    // Бинарный пакет 0xF1 -> упаковываем в base64 для совместимости с HTTP-пиром
    const b64 = Buffer.from(data).toString("base64");
    const targetRole = ws.role === "host" ? "guest" : "host";
    const targetWs = targetRole === "host" ? room.hostWs : room.guestWs;
    const targetType = targetRole === "host" ? room.hostType : room.guestType;
    if (targetType === "ws" && targetWs && targetWs.readyState === WebSocket.OPEN) {
      targetWs.send(data, { binary: true });
    } else if (targetType === "http") {
      pushToPeer(room, ws.role, { t: "bin", b64 });
    }
  });

  ws.on("close", () => {
    const room = rooms.get(ws.roomCode);
    if (!room) return;
    pushToPeer(room, ws.role, { t: "peer_left" });
    if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) room.hostWs.close(1000, "Peer disconnected");
    if (room.guestWs && room.guestWs.readyState === WebSocket.OPEN) room.guestWs.close(1000, "Peer disconnected");
    rooms.delete(ws.roomCode);
  });
});

setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms.entries()) {
    if (now - room.lastSeen > 45000) {
      rooms.delete(code);
    }
  }
}, 15000);

server.listen(PORT, () => console.log(`Marmeladki Relay listening on ${PORT}`));
