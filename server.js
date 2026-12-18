/* ============================================================
   极速狂飙 · 多人联机服务器（Node.js，零第三方依赖）
   ============================================================ */
'use strict';

const http = require('http');
const crypto = require('crypto');

// 兼容 Render / Uppcoder 等平台的 PORT 环境变量
const PORT = Number(process.env.PORT || process.env.APP_PORT) || 8080;
const MAX_PLAYERS = 4;
const ROOM_TTL = 2 * 60 * 60 * 1000;
const MAX_MSG = 4096;
const ROOM_CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

const rooms = new Map();

function now() { return Date.now(); }

function newRoomCode() {
  for (let attempt = 0; attempt < 200; attempt++) {
    let code = '';
    const bytes = crypto.randomBytes(4);
    for (let i = 0; i < 4; i++) code += ROOM_CODE_ALPHABET[bytes[i] % ROOM_CODE_ALPHABET.length];
    if (!rooms.has(code)) return code;
  }
  return 'R' + (Math.floor(Math.random() * 9000) + 1000);
}

function makeRoom(code, host) {
  const room = { code, host: host.id, players: new Map(), clients: new Set(), createdAt: now(), lastActive: now(), emptySince: 0 };
  rooms.set(code, room);
  return room;
}

function touch(room) { room.lastActive = now(); }

function sendJson(ws, obj) {
  if (ws.readyState !== 1) return;
  try { ws.send(JSON.stringify(obj)); } catch (_) {}
}

function encodeFrame(text) {
  const payload = Buffer.from(text, 'utf8');
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.from([0x81, len]);
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x81; header[1] = 126; header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x81; header[1] = 127; header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payload]);
}

function createWs(socket) {
  const listeners = { message: [], close: [], pong: [] };
  const ws = {
    readyState: 1,
    socket,
    on(ev, fn) { if (listeners[ev]) listeners[ev].push(fn); },
    emit(ev, ...a) { (listeners[ev] || []).forEach(fn => { try { fn(...a); } catch (_) {} }); },
    send(text) {
      if (ws.readyState !== 1) return;
      try { socket.write(encodeFrame(text)); } catch (_) { ws.close(); }
    },
    close() {
      if (ws.readyState >= 2) return;
      ws.readyState = 2;
      try { socket.end(); } catch (_) {}
      ws.emit('close');
    },
  };

  let buffer = Buffer.alloc(0);
  socket.on('data', (chunk) => {
    buffer = Buffer.concat([buffer, chunk]);
    while (buffer.length >= 2) {
      const b0 = buffer[0], b1 = buffer[1];
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let offset = 2;
      if (len === 126) {
        if (buffer.length < 4) return;
        len = buffer.readUInt16BE(2); offset = 4;
      } else if (len === 127) {
        if (buffer.length < 10) return;
        const big = buffer.readBigUInt64BE(2);
        if (big > BigInt(MAX_MSG)) { ws.close(); return; }
        len = Number(big); offset = 10;
      }
      if (len > MAX_MSG) { ws.close(); return; }
      let maskKey = null;
      if (masked) {
        if (buffer.length < offset + 4) return;
        maskKey = buffer.slice(offset, offset + 4); offset += 4;
      }
      if (buffer.length < offset + len) return;
      const payload = Buffer.from(buffer.slice(offset, offset + len));
      buffer = buffer.slice(offset + len);
      if (masked && maskKey) for (let i = 0; i < payload.length; i++) payload[i] ^= maskKey[i % 4];

      if (opcode === 0x8) { ws.close(); return; }
      if (opcode === 0x9) { // Ping -> Pong 原样带回
        try {
          let pongHeader;
          if (payload.length < 126) {
            pongHeader = Buffer.from([0x8a, payload.length]);
          } else {
            pongHeader = Buffer.alloc(4);
            pongHeader[0] = 0x8a; pongHeader[1] = 126; pongHeader.writeUInt16BE(payload.length, 2);
          }
          socket.write(Buffer.concat([pongHeader, payload]));
        } catch (_) {}
        continue;
      }
      if (opcode === 0xa) { ws.emit('pong'); continue; }
      if (opcode === 0x1) ws.emit('message', payload.toString('utf8'));
    }
  });
  socket.on('close', () => { if (ws.readyState < 3) { ws.readyState = 3; ws.emit('close'); } });
  socket.on('error', () => { try { ws.close(); } catch (_) {} });
  return ws;
}

function attachWs(ws) {
  ws.room = null;
  ws.playerId = null;
  ws.on('message', (raw) => {
    if (raw.length > MAX_MSG) return;
    let msg;
    try { msg = JSON.parse(raw.toString('utf8')); } catch (_) { return; }
    if (!msg || typeof msg.t !== 'string') return;
    handle(ws, msg);
  });
  ws.on('close', () => cleanup(ws));
}

function broadcast(room, msg, exceptWs) {
  for (const client of room.clients) {
    if (client === exceptWs) continue;
    sendJson(client, msg);
  }
}

function rosterOf(room) {
  const list = [];
  for (const p of room.players.values()) list.push(p);
  list.sort((a, b) => (a.host ? 0 : 1) - (b.host ? 0 : 1));
  return list.slice(0, MAX_PLAYERS).map(p => ({ id: p.id, name: p.name, car: p.car }));
}

function pushRoster(room) {
  broadcast(room, { t: 'roster', players: rosterOf(room) });
}

function handle(ws, msg) {
  const room = ws.room;
  switch (msg.t) {
    case 'join':
    case 'create': {
      if (ws.room) removeClient(ws);
      const id = String(msg.id || '').slice(0, 16);
      if (!id) { sendJson(ws, { t: 'error', code: 'bad_id', msg: '缺少玩家标识' }); return; }
      const name = String(msg.name || '玩家').slice(0, 12) || '玩家';
      const car = typeof msg.car === 'string' ? msg.car.slice(0, 16) : 'hatch';
      const wantHost = msg.t === 'create' || msg.host === true;
      let target = null;
      const code = String(msg.room || '').toUpperCase();
      if (code && rooms.has(code)) {
        target = rooms.get(code);
        if (target.players.size >= MAX_PLAYERS && !target.players.has(id)) {
          sendJson(ws, { t: 'error', code: 'room_full', msg: '房间已满（最多 4 人）' });
          return;
        }
        if (wantHost && target.host && target.host !== id) {
          sendJson(ws, { t: 'error', code: 'room_taken', msg: '这个房间号已被占用' });
          return;
        }
      } else if (code) {
        sendJson(ws, { t: 'error', code: 'room_missing', msg: '房间不存在，检查房间号或让房主重新创建' });
        return;
      } else if (!wantHost) {
        sendJson(ws, { t: 'error', code: 'room_missing', msg: '缺少房间号' });
        return;
      } else {
        target = makeRoom(newRoomCode(), { id });
      }
      ws.room = target;
      ws.playerId = id;
      const isHost = target.host === id;
      target.players.set(id, { id, name, car, host: isHost });
      target.clients.add(ws);
      target.emptySince = 0;
      touch(target);
      sendJson(ws, { t: 'room', room: target.code, host: target.host });
      pushRoster(target);
      break;
    }
    case 'profile': {
      if (!room) return;
      const p = room.players.get(ws.playerId);
      if (!p) return;
      if (typeof msg.name === 'string' && msg.name.trim()) p.name = msg.name.trim().slice(0, 12);
      if (typeof msg.car === 'string') p.car = msg.car.slice(0, 16);
      touch(room);
      pushRoster(room);
      break;
    }
    case 'state': {
      if (!room) return;
      if (String(msg.id || '') !== ws.playerId) return;
      touch(room);
      broadcast(room, msg, ws);
      break;
    }
    case 'start': {
      if (!room) return;
      if (room.host !== ws.playerId) return;
      if (room.players.size < 2) { sendJson(ws, { t: 'error', code: 'need_more', msg: '至少需要 2 名玩家' }); return; }
      touch(room);
      broadcast(room, { t: 'start', id: ws.playerId, map: String(msg.map || '') }, ws);
      break;
    }
    case 'finish': {
      if (!room) return;
      if (String(msg.id || '') !== ws.playerId) return;
      touch(room);
      broadcast(room, msg, ws);
      break;
    }
    case 'board': {
      if (!room) return;
      if (room.host !== ws.playerId) return;
      if (!msg.board || typeof msg.board !== 'object') return;
      touch(room);
      broadcast(room, { t: 'board', board: sanitizeBoard(msg.board) }, ws);
      break;
    }
    case 'leave': {
      removeClient(ws);
      break;
    }
    default:
      break;
  }
}

function sanitizeBoard(board) {
  const out = {};
  for (const id of ['lan-hill', 'lan-hwy', 'lan-city']) {
    const list = Array.isArray(board[id]) ? board[id].slice(0, 20) : [];
    out[id] = list.map(e => ({
      name: String(e && e.name || '玩家').slice(0, 12),
      time: Math.round(Number(e && e.time || 0) * 100) / 100,
      car: String(e && e.car || '').slice(0, 16),
      ts: Number(e && e.ts) || Date.now(),
    })).filter(e => isFinite(e.time) && e.time > 0);
  }
  return out;
}

function removeClient(ws) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  room.clients.delete(ws);
  if (ws.playerId) {
    room.players.delete(ws.playerId);
    broadcast(room, { t: 'bye', id: ws.playerId });
  }
  if (room.players.size === 0) {
    room.emptySince = now();
  } else {
    room.emptySince = 0;
  }
  pushRoster(room);
}

function cleanup(ws) {
  if (ws._closed) return;
  ws._closed = true;
  removeClient(ws);
}

setInterval(() => {
  const t = now();
  for (const [code, room] of rooms) {
    if (room.players.size === 0 && t - (room.emptySince || room.lastActive) > ROOM_TTL) rooms.delete(code);
    else if (t - room.lastActive > ROOM_TTL) rooms.delete(code);
  }
}, 60 * 1000).unref();

const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: true, service: 'asphalt-rush-multiplayer', rooms: rooms.size }));
    return;
  }
  res.writeHead(404); res.end();
});

server.on('upgrade', (req, socket) => {
  try { socket.setNoDelay(true); } catch (_) {}
  const key = String(req.headers['sec-websocket-key'] || '');
  if (!key) { socket.end('HTTP/1.1 400 Bad Request\r\n\r\n'); return; }
  const accept = crypto.createHash('sha1')
    .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + accept + '\r\n\r\n'
  );
  attachWs(createWs(socket));
});

server.listen(PORT, '0.0.0.0', () => {
  console.log('极速狂飙多人联机服务器已启动，端口 ' + PORT);
  console.log('  健康检查路径：/health');
});