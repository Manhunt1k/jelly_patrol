const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const rooms = new Map();

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("Marmeladki Relay OK | Active rooms: " + rooms.size);
});

const wss = new WebSocketServer({ server, perMessageDeflate: false });

wss.on("connection", (ws, req) => {
  if (req.socket) req.socket.setNoDelay(true);

  const url = new URL(req.url, `http://${req.headers.host}`);
  const role = url.searchParams.get("role");
  const code = (url.searchParams.get("code") || "").trim();

  if (role === "host") {
    let roomCode = code;
    while (!roomCode || rooms.has(roomCode)) {
      roomCode = String(Math.floor(1000 + Math.random() * 9000));
    }
    rooms.set(roomCode, { host: ws, guest: null });
    ws.roomCode = roomCode;
    ws.role = "host";
    ws.send(JSON.stringify({ t: "room_code", code: roomCode }));
  } else if (role === "guest") {
    const room = rooms.get(code);
    if (!room || !room.host || room.guest) {
      ws.send(JSON.stringify({ t: "err", reason: !room ? "No room " + code : "Room full" }));
      ws.close();
      return;
    }
    room.guest = ws;
    ws.roomCode = code;
    ws.role = "guest";
    ws.send(JSON.stringify({ t: "joined", code }));
    room.host.send(JSON.stringify({ t: "guest_joined" }));
  } else {
    ws.close();
    return;
  }

  ws.on("message", (data, isBinary) => {
    const room = rooms.get(ws.roomCode);
    if (!room) return;
    const target = ws.role === "host" ? room.guest : room.host;
    if (target && target.readyState === 1) {
      target.send(data, { binary: isBinary });
    }
  });

  ws.on("close", () => {
    const room = rooms.get(ws.roomCode);
    if (!room) return;
    if (ws.role === "host") {
      if (room.guest && room.guest.readyState === 1) {
        room.guest.send(JSON.stringify({ t: "host_left" }));
        room.guest.close();
      }
      rooms.delete(ws.roomCode);
    } else if (ws.role === "guest") {
      room.guest = null;
      if (room.host && room.host.readyState === 1) {
        room.host.send(JSON.stringify({ t: "guest_left" }));
      }
    }
  });
});

server.listen(PORT, () => console.log("Relay listening on port", PORT));
