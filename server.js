/* ============================================================
   极速狂飙 · 多人联机服务器（Node.js，零第三方依赖）
   ============================================================ */
'use strict';

const http = require('http');
const crypto = require('crypto');

// 兼容 NobleHost / Render / Uppcoder 等平台的端口环境变量
const PORT = Number(process.env.SERVER_PORT || process.env.PORT || process.env.APP_PORT) || 8080;
const MAX_PLAYERS = 4;
const ROOM_TTL = 2 * 60 * 60 * 1000;
const MAX_MSG = 4096;
const ROOM_CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

// 下发校验参数：与客户端 LAN_GUARD 同量级，服务端做转发前的兜底
const MAX_SPEED_MS = 455;         // 速度限速上限（米/秒），与客户端 maxSpeedMS 对齐
const MAX_TOP_KMH = MAX_SPEED_MS * 3.6;  // 换算 km/h，供 state 速度校验/钳位
const MAX_JUMP_M = 200;           // 单条 state 允许的最大位移（米），超过即丢弃
const STATE_RATE = 16;            // 每连接每秒最多转发的 state 条数（客户端 12.5Hz）
const CLOCK_SLACK = 45;           // 客户端完赛时间与服务端计时允许偏差（秒）

// 比赛已耗时（秒）：房主暂停（全员暂停）期间计时冻结，成员个人暂停不影响
// race.pausedMs = 已结算的暂停毫秒；race.pausedSince = 当前暂停段起点（0 = 未暂停）
function raceElapsed(race, t) {
  if (!race || !race.go) return 0;
  return (t - race.go - race.pausedMs - (race.pausedSince ? t - race.pausedSince : 0)) / 1000;
}
const STALE_MS = 90 * 1000;       // 超过此时长无任何消息的连接判定掉线

const rooms = new Map();
const clients = new Set();        // 全部 WebSocket，用于心跳清理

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

function clampNum(v, lo, hi) {
  const n = Number(v);
  if (!isFinite(n)) return 0;
  return Math.max(lo, Math.min(hi, n));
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
  ws.lastSeen = now();
  ws._rate = { sec: 0, n: 0 };
  ws._lastPos = null;
  clients.add(ws);
  ws.on('message', (raw) => {
    if (raw.length > MAX_MSG) return;
    let msg;
    try { msg = JSON.parse(raw.toString('utf8')); } catch (_) { return; }
    if (!msg || typeof msg.t !== 'string') return;
    handle(ws, msg);
  });
  ws.on('close', () => { clients.delete(ws); cleanup(ws); });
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

// 就绪收集：全员（当前仍在房的玩家）都 ready 且未 go 过 → 广播 go，统一起跑
function maybeGo(room) {
  const race = room.race;
  if (!race || race.go) return;
  if (race.ready.size < room.players.size) return;
  race.go = now();
  race.t0 = race.go;   // 起跑以 go 时刻为计时基准
  broadcast(room, { t: 'go', map: race.map, ts: race.go });
}

// 服务器定频下发：聚合全体玩家位置快照，每连接剔除自己的 id，并带服务器计时 elapsed
// 排名由服务器统一计算：按 lap+pr 降序排全员，客户端不再本地比较
function pushSnap(room) {
  const race = room.race;
  if (!race || !race.go) return;
  if (room.players.size === 0) return;
  // 全员进度：在房玩家都纳入；还没上报过位置的按 lap=0/pr=0 排最后
  const prog = pid => {
    const p = race.pose[pid];
    return p ? p.lap + p.pr : 0;
  };
  const ranks = [...room.players.keys()].sort((a, b) => prog(b) - prog(a));
  const base = { t: 'snap', ts: now(), elapsed: raceElapsed(race, now()), ranks };
  for (const client of room.clients) {
    const list = [];
    for (const pid in race.pose) {
      if (pid === client.playerId) continue;
      const p = race.pose[pid];
      if (!p) continue;
      list.push({ id: pid, x: p.x, y: p.y, z: p.z, h: p.h, v: p.v, lap: p.lap, pr: p.pr });
    }
    // 即使暂时没有对手位置也照发（携带 ranks），保证自己的名次始终有权威来源
    sendJson(client, Object.assign({ players: list }, base));
  }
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
      target.players.set(id, { id, name, car, host: isHost, joinAt: now() });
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
      ws.lastSeen = now();
      // 限流：每连接每秒最多 STATE_RATE 条，超出丢弃（客户端本身 12.5Hz）
      const sec = Math.floor(now() / 1000);
      const r = ws._rate;
      if (sec !== r.sec) { r.sec = sec; r.n = 0; }
      if (r.n >= STATE_RATE) return;
      r.n++;
      // 下发校验：数值必须有限，速度不超物理上限，位移不超单帧极限
      const v = Number(msg.v);
      if (!isFinite(v) || v < 0 || v > MAX_TOP_KMH) return;
      const x = Number(msg.x), z = Number(msg.z);
      if (!isFinite(x) || !isFinite(z)) return;
      const lp = ws._lastPos;
      if (lp && (Math.abs(x - lp.x) > MAX_JUMP_M || Math.abs(z - lp.z) > MAX_JUMP_M)) return;
      ws._lastPos = { x, z };
      // 位置聚合到 race.pose，由 snap 定时器统一 0.1s 下发，不来回一条转一条
      const race = room.race;
      if (race) {
        race.pose[ws.playerId] = {
          x: clampNum(x, -1e5, 1e5), y: clampNum(msg.y, -1e4, 1e4), z: clampNum(z, -1e5, 1e5),
          h: clampNum(msg.h, -1e5, 1e5), v: Math.round(clampNum(v, 0, MAX_TOP_KMH)),
          lap: Math.max(0, Math.floor(Number(msg.lap) || 0)), pr: clampNum(msg.pr, 0, 1),
        };
      }
      break;
    }
    case 'pause': {
      if (!room) return;
      if (String(msg.id || '') !== ws.playerId) return;
      if (msg.on !== true && msg.on !== false) return;
      touch(room);
      ws.lastSeen = now();
      // 房主暂停 = 全员暂停：冻结比赛计时；成员个人暂停只是提示，计时照走
      if (room.race && room.host === ws.playerId) {
        const t = now();
        if (msg.on === true && !room.race.pausedSince) room.race.pausedSince = t;
        else if (msg.on === false && room.race.pausedSince) {
          room.race.pausedMs += t - room.race.pausedSince;
          room.race.pausedSince = 0;
        }
      }
      broadcast(room, { t: 'pause', id: ws.playerId, on: msg.on === true, host: room.host === ws.playerId }, ws);
      break;
    }
    case 'restart': {
      if (!room) return;
      if (room.host !== ws.playerId) return;
      touch(room);
      ws.lastSeen = now();
      // 重开同样走就绪收集：全员确认后再统一发 go
      room.race = { map: String(msg.map || ''), t0: now(), go: 0, finished: [], ready: new Set(), pose: {}, pausedMs: 0, pausedSince: 0 };
      broadcast(room, { t: 'start', id: ws.playerId, map: room.race.map, ts: room.race.t0 }, ws);
      break;
    }
    case 'start': {
      if (!room) return;
      if (room.host !== ws.playerId) return;
      if (room.players.size < 2) { sendJson(ws, { t: 'error', code: 'need_more', msg: '至少需要 2 名玩家' }); return; }
      touch(room);
      ws.lastSeen = now();
      // 服务端挂起比赛时钟，广播 start 让全员进入就绪态；等 ready 收齐后由 go 统一开赛
      room.race = { map: String(msg.map || ''), t0: now(), go: 0, finished: [], ready: new Set(), pose: {}, pausedMs: 0, pausedSince: 0 };
      broadcast(room, { t: 'start', id: ws.playerId, map: room.race.map, ts: room.race.t0 }, ws);
      maybeGo(room);   // 若只有房主一人仍需等全员，由 ready/离开再次触发
      break;
    }
    case 'ready': {
      if (!room) return;
      if (String(msg.id || '') !== ws.playerId) return;
      touch(room);
      ws.lastSeen = now();
      const race = room.race;
      if (!race || race.go) return;
      race.ready.add(ws.playerId);
      maybeGo(room);
      break;
    }
    case 'finish': {
      if (!room) return;
      if (String(msg.id || '') !== ws.playerId) return;
      touch(room);
      ws.lastSeen = now();
      const race = room.race;
      if (!race) { broadcast(room, msg, ws); break; }
      const elapsed = raceElapsed(race, now());
      const ct = Number(msg.time);
      // 交叉校验：服务端计时与客户端自报时间偏差过大，视为异常成绩拒收
      if (!isFinite(elapsed) || elapsed <= 0) return;
      if (isFinite(ct) && Math.abs(ct - elapsed) > CLOCK_SLACK) {
        sendJson(ws, { t: 'reject', id: ws.playerId });
        return;
      }
      race.finished.push({ id: ws.playerId, name: String(msg.name || '玩家').slice(0, 12),
        time: Math.round(elapsed * 100) / 100 });
      race.finished.sort((a, b) => a.time - b.time);
      broadcast(room, { t: 'finish', id: ws.playerId, name: msg.name, car: msg.car,
        time: race.finished[race.finished.length - 1].time, order: race.finished }, ws);
      // 全员完赛：广播最终排名
      if (race.finished.length >= room.players.size) {
        broadcast(room, { t: 'raceover', order: race.finished });
        room.race = null;
      }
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
    case 'quit': {
      // 房主退出比赛回房间 → 通知其他成员一起退回房间（不离开房间）
      if (!room) return;
      if (room.host !== ws.playerId) return;
      touch(room);
      ws.lastSeen = now();
      broadcast(room, { t: 'quit', id: ws.playerId }, ws);
      break;
    }
    case 'leave': {
      removeClient(ws, false);
      break;
    }
    case 'dissolve': {
      if (room && room.host === ws.playerId) removeClient(ws, true);
      break;
    }
    default:
      break;
  }
}

function sanitizeBoard(board) {
  const out = {};
  for (const id of ['lan-hill', 'lan-ring', 'lan-suburb', 'lan-city']) {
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

function removeClient(ws, dissolveRoom) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  room.clients.delete(ws);
  if (ws.playerId) {
    room.players.delete(ws.playerId);
    broadcast(room, { t: 'bye', id: ws.playerId });
  }
  // 房主主动解散房间：全员踢出、房间删除，无继承
  if (dissolveRoom) {
    for (const c of room.clients) {
      sendJson(c, { t: 'room_gone', msg: '房主已关闭房间' });
      c.room = null;
      c.playerId = null;
    }
    rooms.delete(room.code);
    return;
  }
  // 房主离开（退出/掉线）且房间还有其他玩家：房主转让给加入最早的玩家，房间保留
  if (room.host === ws.playerId && room.players.size > 0) {
    const list = [...room.players.entries()];
    list.sort((a, b) => a[1].joinAt - b[1].joinAt);
    const next = list[0][0];
    room.host = next;
    room.players.get(next).host = true;
    broadcast(room, { t: 'host_change', host: next, from: ws.playerId });
    pushRoster(room);
    return;
  }
  if (room.players.size === 0) {
    room.emptySince = now();
  } else {
    room.emptySince = 0;
    // 还在等全员就绪时有人离开：重新判断剩余玩家是否齐全，避免永远等不到 go
    const race = room.race;
    if (race && !race.go) { race.ready.delete(ws.playerId); maybeGo(room); }
    pushRoster(room);
  }
}

function cleanup(ws) {
  if (ws._closed) return;
  ws._closed = true;
  removeClient(ws);
}

setInterval(() => {
  const t = now();
  // 心跳清理：长时间无任何消息的连接直接断开，触发房间名单更新
  for (const ws of clients) {
    if (ws.readyState === 1 && t - ws.lastSeen > STALE_MS) ws.close();
  }
  for (const [code, room] of rooms) {
    if (room.players.size === 0 && t - (room.emptySince || room.lastActive) > ROOM_TTL) rooms.delete(code);
    else if (t - room.lastActive > ROOM_TTL) rooms.delete(code);
  }
}, 60 * 1000).unref();

// 服务器定频下发车辆位置快照：比赛进行中每 0.1s 聚合广播一次（携服务器计时 elapsed）
setInterval(() => {
  for (const room of rooms.values()) {
    if (room.race && room.race.go && room.players.size > 0) pushSnap(room);
  }
}, 100).unref();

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