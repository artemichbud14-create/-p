// GTA: San Andreas Online — server (rooms + voice signaling + sync relay)
// Minimal additions per spec section 3. Static + /health + WS /ws.
"use strict";
const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 64;
const MAX_FRAME = 64 * 1024;
const RATE_LIMIT = 30; // msgs per second per client
const CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"; // no 0/O, 1/I

const rooms = new Map(); // code -> {code,name,visibility,ownerId,clients:Set,createdAt}
const clients = new Set(); // ws with .clientId,.nick,.roomCode,.voiceOn,.rate[]

function genCode() {
  for (let attempt = 0; attempt < 50; attempt++) {
    const len = 5 + Math.floor(Math.random() * 2); // 5-6
    let code = "";
    for (let i = 0; i < len; i++) code += CODE_ALPHABET[Math.floor(Math.random() * CODE_ALPHABET.length)];
    if (!rooms.has(code)) return code;
  }
  return null;
}
function cleanRoomName(v) {
  let s = String(v || "").trim().replace(/[<>"']/g, "").slice(0, 24);
  if (!s) s = "Комната";
  return s;
}
function cleanNick(v) {
  let s = String(v || "").trim().replace(/[<>"']/g, "").slice(0, 16);
  if (!s) s = "Игрок";
  return s;
}
function validCode(c) {
  return typeof c === "string" && /^[A-Z0-9]{4,8}$/.test(c);
}
function roomPlayers(room) {
  const out = [];
  for (const ws of room.clients) out.push({ id: ws.clientId, nick: ws.nick || "Игрок", voice: !!ws.voiceOn });
  return out;
}
function publicRoomsList() {
  const list = [];
  for (const room of rooms.values()) {
    if (room.visibility !== "public") continue;
    list.push({ code: room.code, name: room.name, players: room.clients.size, max: MAX_PLAYERS });
  }
  return list;
}
function send(ws, obj) {
  if (ws.readyState === 1) {
    try { ws.send(JSON.stringify(obj)); } catch (e) {}
  }
}
function broadcastRooms() {
  const list = publicRoomsList();
  for (const ws of clients) send(ws, { type: "rooms", list });
}
function broadcastToRoom(room, obj, exceptWs) {
  for (const ws of room.clients) {
    if (ws !== exceptWs) send(ws, obj);
  }
}
function leaveRoom(ws, silent) {
  const code = ws.roomCode;
  if (!code) return;
  const room = rooms.get(code);
  ws.roomCode = null;
  ws.voiceOn = false;
  if (!room) return;
  room.clients.delete(ws);
  if (!silent) {
    broadcastToRoom(room, { type: "bye", id: ws.clientId, nick: ws.nick });
    broadcastToRoom(room, { type: "room_update", code: room.code, players: roomPlayers(room) });
  }
  if (room.clients.size === 0) rooms.delete(code);
  broadcastRooms();
}
function joinRoom(ws, room) {
  ws.roomCode = room.code;
  room.clients.add(ws);
  const players = roomPlayers(room);
  send(ws, { type: "room_ok", code: room.code, name: room.name, visibility: room.visibility, players, owner: room.ownerId, myId: ws.clientId });
  broadcastToRoom(room, { type: "hello", id: ws.clientId, nick: ws.nick }, ws);
  broadcastToRoom(room, { type: "room_update", code: room.code, players });
  broadcastRooms();
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://localhost`);
  if (url.pathname === "/health") {
    let voice = 0;
    for (const ws of clients) if (ws.voiceOn) voice++;
    res.writeHead(200, { "Content-Type": "application/json", "Access-Control-Allow-Origin": "*" });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, voice, players: clients.size }));
    return;
  }
  if (url.pathname === "/" || url.pathname === "/index.html") {
    const file = path.join(__dirname, "index.html");
    fs.readFile(file, (err, data) => {
      if (err) { res.writeHead(500); res.end("no index.html"); return; }
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
      res.end(data);
    });
    return;
  }
  res.writeHead(404, { "Content-Type": "text/plain" });
  res.end("not found");
});

const wss = new WebSocketServer({ server, path: "/ws" });
wss.on("connection", (ws) => {
  ws.clientId = "p" + Math.random().toString(36).slice(2, 8);
  ws.nick = "Игрок";
  ws.roomCode = null;
  ws.voiceOn = false;
  ws.rate = [];
  clients.add(ws);

  ws.on("message", (data) => {
    if (data.length > MAX_FRAME) return;
    const now = Date.now();
    ws.rate = ws.rate.filter((t) => now - t < 1000);
    if (ws.rate.length >= RATE_LIMIT) return;
    ws.rate.push(now);
    let m;
    try { m = JSON.parse(data.toString()); } catch (e) { return; }
    if (!m || !m.type) return;

    if (m.type === "hello") {
      if (typeof m.id === "string" && /^[A-Za-z0-9_-]{1,32}$/.test(m.id)) ws.clientId = m.id;
      ws.nick = cleanNick(m.nick);
      if (ws.roomCode) {
        const room = rooms.get(ws.roomCode);
        if (room) broadcastToRoom(room, { type: "hello", id: ws.clientId, nick: ws.nick }, ws);
      }
      return;
    }
    if (m.type === "room_list") {
      send(ws, { type: "rooms", list: publicRoomsList() });
      return;
    }
    if (m.type === "room_create") {
      const name = cleanRoomName(m.name);
      const visibility = m.visibility === "private" ? "private" : "public";
      let code = null;
      if (m.code !== undefined && m.code !== null && m.code !== "") {
        code = String(m.code).toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 8);
        if (!validCode(code)) { send(ws, { type: "room_err", text: "Неверный код" }); return; }
        if (rooms.has(code)) { send(ws, { type: "room_err", text: "Комната уже существует" }); return; }
      } else {
        code = genCode();
        if (!code) { send(ws, { type: "room_err", text: "Не удалось создать комнату" }); return; }
      }
      if (ws.roomCode) leaveRoom(ws, true);
      const room = { code, name, visibility, ownerId: ws.clientId, clients: new Set(), createdAt: Date.now() };
      rooms.set(code, room);
      joinRoom(ws, room);
      return;
    }
    if (m.type === "room_join") {
      const code = String(m.code || "").toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 8);
      if (!validCode(code)) { send(ws, { type: "room_err", text: "Неверный код" }); return; }
      const room = rooms.get(code);
      if (!room) { send(ws, { type: "room_err", text: "Комната не найдена" }); return; }
      if (room.clients.size >= MAX_PLAYERS) { send(ws, { type: "room_err", text: "Комната заполнена" }); return; }
      if (ws.roomCode && ws.roomCode !== code) leaveRoom(ws, true);
      joinRoom(ws, room);
      return;
    }
    if (m.type === "room_leave") {
      leaveRoom(ws, false);
      return;
    }
    if (m.type === "rtc") {
      if (!ws.roomCode) return;
      const room = rooms.get(ws.roomCode);
      if (!room) return;
      if (!m.to || !m.kind || m.kind === undefined) return;
      if (m.kind !== "offer" && m.kind !== "answer" && m.kind !== "ice") return;
      let target = null;
      for (const c of room.clients) if (c.clientId === m.to) { target = c; break; }
      if (!target) return;
      send(target, { type: "rtc", from: ws.clientId, kind: m.kind, data: m.data });
      return;
    }
    if (m.type === "voice") {
      ws.voiceOn = !!m.on;
      if (ws.roomCode) {
        const room = rooms.get(ws.roomCode);
        if (room) {
          broadcastToRoom(room, { type: "voice", id: ws.clientId, on: ws.voiceOn });
          broadcastToRoom(room, { type: "room_update", code: room.code, players: roomPlayers(room) });
        }
      }
      return;
    }
    if (m.type === "s") {
      if (!ws.roomCode) return;
      const room = rooms.get(ws.roomCode);
      if (!room) return;
      broadcastToRoom(room, { type: "s", id: ws.clientId, nick: ws.nick, x: m.x, y: m.y, z: m.z, yaw: m.yaw, inCar: m.inCar, carX: m.carX, carZ: m.carZ, carYaw: m.carYaw, hp: m.hp }, ws);
      return;
    }
    if (m.type === "chat") {
      if (!ws.roomCode) return;
      const room = rooms.get(ws.roomCode);
      if (!room) return;
      const text = String(m.text || "").trim().replace(/[<>"']/g, "").slice(0, 120);
      if (!text) return;
      broadcastToRoom(room, { type: "chat", id: ws.clientId, nick: ws.nick, text }, ws);
      return;
    }
    if (m.type === "ping") {
      send(ws, { type: "pong", t: m.t });
      return;
    }
  });

  ws.on("close", () => {
    leaveRoom(ws, false);
    clients.delete(ws);
  });
  ws.on("error", () => {
    try { ws.close(); } catch (e) {}
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`GTA Online server on http://0.0.0.0:${PORT} ws /ws`);
});
