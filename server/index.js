// server/index.js
// TalkBridge WebSocket Relay Server
// Deploy free on Render.com or Railway.app
//
// How to deploy on Render (free):
//  1. Push this file to a GitHub repo (just the /server folder)
//  2. Go to render.com → New → Web Service
//  3. Connect your repo, set Start Command: node index.js
//  4. Done — copy the wss:// URL into SocketService.ts

const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3001;
const wss  = new WebSocketServer({ port: PORT });

// rooms: Map<roomCode, Set<{ws, name, lang}>>
const rooms = new Map();

function getRoom(code) {
  if (!rooms.has(code)) rooms.set(code, new Set());
  return rooms.get(code);
}

function broadcast(room, data, excludeWs = null) {
  const msg = JSON.stringify(data);
  for (const client of room) {
    if (client.ws !== excludeWs && client.ws.readyState === 1) {
      client.ws.send(msg);
    }
  }
}

wss.on('connection', (ws) => {
  let client = null; // { ws, name, lang, roomCode }

  ws.on('message', (raw) => {
    let data;
    try { data = JSON.parse(raw); } catch { return; }

    if (data.type === 'ping') {
      ws.send(JSON.stringify({ type: 'pong' }));
      return;
    }

    if (data.type === 'join') {
      const room = getRoom(data.roomCode);

      // Max 2 people per room
      if (room.size >= 2) {
        ws.send(JSON.stringify({ type: 'error', msg: 'Room is full' }));
        return;
      }

      client = { ws, name: data.name, lang: data.lang, roomCode: data.roomCode };
      room.add(client);

      // Confirm join to this user
      ws.send(JSON.stringify({ type: 'joined', roomCode: data.roomCode }));

      // Notify existing peer
      broadcast(room, {
        type: 'peer_joined',
        name: data.name,
        lang: data.lang,
      }, ws);

      // If someone is already in room, tell this user about them
      for (const existing of room) {
        if (existing.ws !== ws) {
          ws.send(JSON.stringify({
            type: 'peer_joined',
            name: existing.name,
            lang: existing.lang,
          }));
        }
      }

      console.log(`[${data.roomCode}] ${data.name} joined (${room.size}/2)`);
      return;
    }

    if (!client) return;

    const room = getRoom(client.roomCode);

    // Forward all other messages to peer
    broadcast(room, { ...data, senderName: client.name }, ws);
  });

  ws.on('close', () => {
    if (!client) return;
    const room = getRoom(client.roomCode);
    room.delete(client);
    broadcast(room, { type: 'peer_left', name: client.name });
    console.log(`[${client.roomCode}] ${client.name} left (${room.size}/2)`);
    if (room.size === 0) rooms.delete(client.roomCode);
  });

  ws.on('error', () => {
    if (client) {
      const room = getRoom(client.roomCode);
      room.delete(client);
    }
  });
});

console.log(`TalkBridge relay server running on port ${PORT}`);
