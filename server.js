const http = require("http");
const fs = require("fs");
const path = require("path");
const os = require("os");

const PORT = Number(process.env.PORT || 8766);
const INDEX_PATH = path.join(__dirname, "index.html");

function getLanIp() {
  const nets = os.networkInterfaces();
  for (const name of Object.keys(nets)) {
    for (const net of nets[name]) {
      if (net.family === "IPv4" && !net.internal) {
        return net.address;
      }
    }
  }
  return "localhost";
}

// In-memory rooms keyed by 4-digit roomCode
const rooms = new Map();

function generateRoomCode() {
  for (let i = 0; i < 40; i++) {
    const code = String(1000 + Math.floor(Math.random() * 9000));
    if (!rooms.has(code)) return code;
  }
  return String(10000 + Math.floor(Math.random() * 89999));
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    let body = "";
    req.on("data", chunk => {
      body += chunk;
      if (body.length > 1024 * 1024) {
        reject(new Error("Payload too large"));
        req.destroy();
      }
    });
    req.on("end", () => {
      try {
        resolve(body ? JSON.parse(body) : {});
      } catch (e) {
        reject(e);
      }
    });
    req.on("error", reject);
  });
}

function sendJson(res, status, data) {
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store"
  });
  res.end(JSON.stringify(data));
}

function buildClientPayload(room, clientId, isAdmin = false) {
  const hs = room.hostState || {};
  const isExplainer = hs.explainerClientId && hs.explainerClientId === clientId;
  let adminConnected = false;
  for (const sub of room.streams.values()) {
    if (sub && sub.isAdmin) { adminConnected = true; break; }
  }

  // Strip unrevealed secret words from public view; only send secretWord to active explainer (or authenticated Admin)
  const payload = {
    roomCode: room.code,
    players: Object.values(room.players),
    hostState: {
      screen: hs.screen || "lobby",
      teams: hs.teams || [],
      activeTeamIdx: hs.activeTeamIdx || 0,
      boards: hs.boards || { adult: [], kids: [] },
      settings: hs.settings || { roundSeconds: 60, finalSeconds: 60, bonusFullCategory: 2 },
      currentRound: hs.publicRound || null,
      finalRound: hs.publicFinal || null,
      lastEvent: hs.lastEvent || null,
      explainerClientId: hs.explainerClientId || null,
      guesserClientId: hs.guesserClientId || null,
      explainerName: hs.explainerName || "",
      guesserName: hs.guesserName || "",
      ko: hs.ko || null,
      tvDisplayOnly: !!hs.tvDisplayOnly,
      randomTeamsMode: !!hs.randomTeamsMode,
      videoModal: hs.videoModal || null
    },
    mySecret: isExplainer ? (hs.secretForExplainer || null) : null,
    adminSecret: isAdmin ? (hs.secretForExplainer || null) : null,
    adminConnected
  };
  return payload;
}

function broadcastRoom(room) {
  room.updatedAt = Date.now();
  for (const [sid, sub] of room.streams.entries()) {
    try {
      const payload = buildClientPayload(room, sub.clientId, sub.isAdmin);
      sub.res.write(`event: state\ndata: ${JSON.stringify(payload)}\n\n`);
    } catch (e) {
      room.streams.delete(sid);
    }
  }
}

// Cleanup stale rooms older than 12 hours
setInterval(() => {
  const cutoff = Date.now() - 12 * 60 * 60 * 1000;
  for (const [code, room] of rooms.entries()) {
    if (room.updatedAt < cutoff) {
      for (const sub of room.streams.values()) {
        try { sub.res.end(); } catch (e) {}
      }
      rooms.delete(code);
    }
  }
}, 30 * 60 * 1000);

const server = http.createServer(async (req, res) => {
  const urlObj = new URL(req.url, `http://${req.headers.host || "localhost"}`);
  const pathname = urlObj.pathname;

  if (req.method === "GET" && (pathname === "/" || pathname === "/index.html")) {
    fs.readFile(INDEX_PATH, "utf8", (err, html) => {
      if (err) {
        res.writeHead(500);
        res.end("Error loading index.html");
        return;
      }
      res.writeHead(200, {
        "Content-Type": "text/html; charset=utf-8",
        "Cache-Control": "no-store"
      });
      res.end(html);
    });
    return;
  }

  if (req.method === "GET" && pathname === "/qrcode.min.js") {
    fs.readFile(path.join(__dirname, "qrcode.min.js"), "utf8", (err, js) => {
      if (err) { res.writeHead(404); res.end("Not found"); return; }
      res.writeHead(200, { "Content-Type": "application/javascript; charset=utf-8", "Cache-Control": "public, max-age=3600" });
      res.end(js);
    });
    return;
  }

  if (req.method === "GET" && (pathname === "/tutorial-basis.mp4" || pathname === "/tutorial-ko.mp4" || pathname === "/tutorial-finale.mp4")) {
    const filePath = path.join(__dirname, path.basename(pathname));
    fs.stat(filePath, (err, stat) => {
      if (err || !stat.isFile()) {
        res.writeHead(404);
        res.end("Video not found");
        return;
      }
      const range = req.headers.range;
      if (range) {
        const parts = range.replace(/bytes=/, "").split("-");
        const start = parseInt(parts[0], 10) || 0;
        const end = parts[1] ? parseInt(parts[1], 10) : stat.size - 1;
        res.writeHead(206, {
          "Content-Range": `bytes ${start}-${end}/${stat.size}`,
          "Accept-Ranges": "bytes",
          "Content-Length": end - start + 1,
          "Content-Type": "video/mp4"
        });
        fs.createReadStream(filePath, { start, end }).pipe(res);
      } else {
        res.writeHead(200, {
          "Content-Length": stat.size,
          "Content-Type": "video/mp4",
          "Accept-Ranges": "bytes"
        });
        fs.createReadStream(filePath).pipe(res);
      }
    });
    return;
  }

  if (req.method === "GET" && pathname === "/api/ping") {
    sendJson(res, 200, { ok: true, lanIp: getLanIp(), port: PORT });
    return;
  }

  if (req.method === "POST" && pathname === "/api/room/create") {
    try {
      const data = await readJsonBody(req);
      const requested = String(data.roomCode || "").replace(/\D/g, "");
      const code = requested && requested.length >= 4 && !rooms.has(requested)
        ? requested
        : generateRoomCode();
      const hostToken = "h_" + Math.random().toString(36).slice(2, 12);
      const adminPin = String(1000 + Math.floor(Math.random() * 9000));
      const room = {
        code,
        hostToken,
        adminPin,
        players: {},
        hostState: data.hostState || {},
        streams: new Map(),
        updatedAt: Date.now()
      };
      rooms.set(code, room);
      sendJson(res, 200, { ok: true, roomCode: code, hostToken, adminPin });
    } catch (e) {
      sendJson(res, 400, { ok: false, error: "Invalid request" });
    }
    return;
  }

  if (req.method === "POST" && pathname === "/api/room/host-state") {
    try {
      const data = await readJsonBody(req);
      const room = rooms.get(String(data.roomCode || ""));
      if (!room) {
        sendJson(res, 404, { ok: false, error: "Raum nicht gefunden" });
        return;
      }
      if (room.hostToken !== data.hostToken) {
        sendJson(res, 403, { ok: false, error: "Ungültiges Host-Token" });
        return;
      }
      room.hostState = data.hostState || {};
      broadcastRoom(room);
      sendJson(res, 200, { ok: true });
    } catch (e) {
      sendJson(res, 400, { ok: false, error: "Invalid request" });
    }
    return;
  }

  if (req.method === "POST" && pathname === "/api/room/assign-teams") {
    try {
      const data = await readJsonBody(req);
      const code = String(data.roomCode || "").replace(/\D/g, "");
      const room = rooms.get(code);
      if (!room) { sendJson(res, 404, { ok: false, error: "Raum nicht gefunden" }); return; }
      if (room.hostToken !== data.hostToken) { sendJson(res, 403, { ok: false, error: "Ungültiges Host-Token" }); return; }
      const map = (data.assignments && typeof data.assignments === "object") ? data.assignments : {};
      let updated = 0;
      for (const [cid, teamId] of Object.entries(map)) {
        if (room.players[cid]) {
          room.players[cid].teamId = String(teamId ?? "");
          updated++;
        }
      }
      broadcastRoom(room);
      sendJson(res, 200, { ok: true, delivered: updated });
    } catch (e) {
      sendJson(res, 400, { ok: false, error: "Invalid request" });
    }
    return;
  }

  if (req.method === "POST" && pathname === "/api/room/close") {
    try {
      const data = await readJsonBody(req);
      const code = String(data.roomCode || "");
      const room = rooms.get(code);
      if (!room) {
        sendJson(res, 200, { ok: true, alreadyClosed: true });
        return;
      }
      if (room.hostToken !== data.hostToken) {
        sendJson(res, 403, { ok: false, error: "Ungültiges Host-Token" });
        return;
      }
      for (const sub of room.streams.values()) {
        try {
          sub.res.write(`event: closed\ndata: {"reason":"closed_by_host"}\n\n`);
          sub.res.end();
        } catch (e) {}
      }
      room.streams.clear();
      rooms.delete(code);
      sendJson(res, 200, { ok: true });
    } catch (e) {
      sendJson(res, 400, { ok: false, error: "Invalid request" });
    }
    return;
  }

  if (req.method === "POST" && pathname === "/api/room/join") {
    try {
      const data = await readJsonBody(req);
      const code = String(data.roomCode || "").trim();
      const room = rooms.get(code);
      if (!room) {
        sendJson(res, 404, { ok: false, error: "Raum-Code nicht gefunden" });
        return;
      }
      const clientId = String(data.clientId || "").trim();
      if (!clientId) {
        sendJson(res, 400, { ok: false, error: "Fehlende Client-ID" });
        return;
      }
      const existing = room.players[clientId] || {};
      room.players[clientId] = {
        clientId,
        name: String(data.name !== undefined ? data.name : (existing.name || "")).trim().slice(0, 28),
        teamId: String(data.teamId !== undefined ? data.teamId : (existing.teamId || "t1")),
        level: (data.level === "kids" || data.level === "adult") ? data.level : (existing.level || "adult"),
        joinedAt: existing.joinedAt || Date.now()
      };
      broadcastRoom(room);
      sendJson(res, 200, { ok: true, state: buildClientPayload(room, clientId) });
    } catch (e) {
      sendJson(res, 400, { ok: false, error: "Invalid request" });
    }
    return;
  }

  if (req.method === "POST" && pathname === "/api/room/leave") {
    try {
      const data = await readJsonBody(req);
      const code = String(data.roomCode || "").trim();
      const clientId = String(data.clientId || "").trim();
      const room = rooms.get(code);
      if (room && clientId && room.players[clientId]) {
        delete room.players[clientId];
        broadcastRoom(room);
      }
      sendJson(res, 200, { ok: true });
    } catch (e) {
      sendJson(res, 400, { ok: false, error: "Invalid request" });
    }
    return;
  }

  if (req.method === "POST" && pathname === "/api/room/admin-auth") {
    try {
      const data = await readJsonBody(req);
      const code = String(data.roomCode || "").replace(/\D/g, "");
      const pin = String(data.adminPin || "").replace(/\D/g, "");
      const room = rooms.get(code);
      if (!room) { sendJson(res, 404, { ok: false, error: "Raum-Code nicht gefunden" }); return; }
      if (!pin || pin !== room.adminPin) { sendJson(res, 403, { ok: false, error: "Falscher Admin-PIN" }); return; }
      sendJson(res, 200, { ok: true, state: buildClientPayload(room, "__admin__", true) });
    } catch (e) {
      sendJson(res, 400, { ok: false, error: "Invalid request" });
    }
    return;
  }

  if (req.method === "POST" && pathname === "/api/room/admin-cmd") {
    try {
      const data = await readJsonBody(req);
      const code = String(data.roomCode || "").replace(/\D/g, "");
      const pin = String(data.adminPin || "").replace(/\D/g, "");
      const room = rooms.get(code);
      if (!room) { sendJson(res, 404, { ok: false, error: "Raum nicht gefunden" }); return; }
      if (!pin || pin !== room.adminPin) { sendJson(res, 403, { ok: false, error: "Ungültiger Admin-PIN" }); return; }
      const msg = `event: admin_cmd\ndata: ${JSON.stringify({ cmd: String(data.cmd || ""), payload: data.payload || {}, ts: Date.now() })}\n\n`;
      let delivered = 0;
      for (const [sid, sub] of room.streams.entries()) {
        if (!sub.isHost) continue;
        try { sub.res.write(msg); delivered++; } catch (e) { room.streams.delete(sid); }
      }
      sendJson(res, 200, { ok: true, delivered });
    } catch (e) {
      sendJson(res, 400, { ok: false, error: "Invalid request" });
    }
    return;
  }

  if (req.method === "GET" && pathname === "/api/stream") {
    const code = String(urlObj.searchParams.get("room") || "");
    const clientId = String(urlObj.searchParams.get("clientId") || "");
    const hostToken = String(urlObj.searchParams.get("hostToken") || "");
    const adminPin = String(urlObj.searchParams.get("adminPin") || "").replace(/\D/g, "");
    const room = rooms.get(code);
    if (!room || !clientId) {
      res.writeHead(404);
      res.end("Room not found");
      return;
    }

    const isHost = Boolean(hostToken && hostToken === room.hostToken);
    const isAdmin = Boolean(adminPin && adminPin === room.adminPin);
    const sid = clientId + "_" + Math.random().toString(36).slice(2, 8);

    res.writeHead(200, {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache, no-transform",
      "Connection": "keep-alive"
    });
    room.streams.set(sid, { clientId, isHost, isAdmin, res });
    res.write(`event: state\ndata: ${JSON.stringify(buildClientPayload(room, clientId, isAdmin))}\n\n`);
    if (isAdmin) broadcastRoom(room);

    const hb = setInterval(() => {
      try { res.write(": ping\n\n"); } catch (e) {}
    }, 15000);

    req.on("close", () => {
      clearInterval(hb);
      if (room.streams.has(sid)) {
        room.streams.delete(sid);
        if (isAdmin) broadcastRoom(room);
      }
    });
    return;
  }

  res.writeHead(404);
  res.end("Not found");
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Die Pyramide Live-Server aktiv: http://localhost:${PORT} (LAN: http://${getLanIp()}:${PORT})`);
});
