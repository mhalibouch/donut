const http = require('http');
const WebSocket = require('ws');

const PORT = process.env.PORT || 8080;
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || 'MohammedHB1605?@';

// ===== Forced update config =====
// بدّل الرقم فـ process.env.MIN_VERSION_CODE (Render → Environment) ولا بدّل الـ fallback هنا:
const MIN_VERSION_CODE = Number(process.env.MIN_VERSION_CODE || 3);
const LATEST_VERSION_CODE = Number(process.env.LATEST_VERSION_CODE || MIN_VERSION_CODE);
const UPDATE_MESSAGE = process.env.UPDATE_MESSAGE ||
  'هذه النسخة لم تعد مدعومة.\nالتحديث متوفر في القناة الرسمية:\nT.me/HaPpyCam0';
const TELEGRAM_URL = 'https://t.me/HaPpyCam0';

const rooms = new Map();
let nextPeerId = 1;
const events = [];
const STARTED_AT = Date.now();

const rateMap = new Map();
const RATE_LIMIT = 20;
const RATE_WINDOW_MS = 60_000;

function rateOk(ip) {
  const now = Date.now();
  let e = rateMap.get(ip);
  if (!e || now - e.ts > RATE_WINDOW_MS) { e = { count: 0, ts: now }; rateMap.set(ip, e); }
  e.count++;
  return e.count <= RATE_LIMIT;
}

function logEvent(type, data = {}) {
  events.push({ ts: Date.now(), type, ...data });
  if (events.length > 300) events.shift();
}

function normalizeIp(ip) {
  if (!ip) return 'unknown';
  let s = String(ip).trim();
  if (s.startsWith('::ffff:')) s = s.slice(7);
  return s || 'unknown';
}

function getClientIp(req) {
  if (!req) return 'unknown';
  const h = req.headers || {};
  const xff = h['x-forwarded-for'];
  if (xff) {
    const first = String(xff).split(',')[0].trim();
    if (first) return normalizeIp(first);
  }
  if (h['cf-connecting-ip']) return normalizeIp(h['cf-connecting-ip']);
  if (h['x-real-ip']) return normalizeIp(h['x-real-ip']);
  return normalizeIp(req.socket && req.socket.remoteAddress);
}

function cors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, X-Admin-Token');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
}

function json(res, code, obj) {
  cors(res);
  res.writeHead(code, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(obj));
}

function checkToken(req, url) {
  const t = req.headers['x-admin-token'] || (url && url.searchParams.get('token'));
  return t === ADMIN_TOKEN;
}

function readBody(req) {
  return new Promise((resolve) => {
    let b = '';
    req.on('data', (c) => { b += c; if (b.length > 1_000_000) { req.destroy(); } });
    req.on('end', () => resolve(b));
  });
}

function snapshot() {
  const roomList = [];
  let publishers = 0, viewers = 0, peersTotal = 0;
  for (const [roomId, room] of rooms) {
    const peers = [];
    for (const [peerId, ws] of room.peers) {
      if (ws.role === 'publisher') publishers++; else viewers++;
      peersTotal++;
      peers.push({
        peerId,
        role: ws.role,
        ip: ws._ip || null,
        connectedAt: ws._connectedAt || null,
        readyState: ws.readyState
      });
    }
    roomList.push({
      roomId,
      maxViewers: room.maxViewers || 1,
      createdAt: room.createdAt || null,
      peers
    });
  }
  roomList.sort((a, b) => (b.createdAt || 0) - (a.createdAt || 0));
  return {
    now: Date.now(),
    uptimeSec: Math.floor((Date.now() - STARTED_AT) / 1000),
    totals: { rooms: rooms.size, publishers, viewers, peers: peersTotal },
    rooms: roomList,
    events: events.slice(-150)
  };
}

async function handleHttp(req, res) {
  const u = new URL(req.url, 'http://localhost');
  if (req.method === 'OPTIONS') { cors(res); res.writeHead(204); res.end(); return; }

  if (u.pathname === '/' || u.pathname === '/health') {
    return json(res, 200, {
      ok: true,
      uptimeSec: Math.floor((Date.now() - STARTED_AT) / 1000),
      rooms: rooms.size
    });
  }

  // ===== Forced update endpoint (public) =====
  if (u.pathname === '/version' && req.method === 'GET') {
    return json(res, 200, {
      minVersionCode: MIN_VERSION_CODE,
      latestVersionCode: LATEST_VERSION_CODE,
      message: UPDATE_MESSAGE,
      telegramUrl: TELEGRAM_URL
    });
  }

  if (!u.pathname.startsWith('/admin')) return json(res, 404, { error: 'not found' });
  if (!checkToken(req, u)) return json(res, 401, { error: 'unauthorized' });

  if (u.pathname === '/admin/state' && req.method === 'GET') {
    return json(res, 200, snapshot());
  }

  if (u.pathname === '/admin/action' && req.method === 'POST') {
    let body;
    try { body = JSON.parse((await readBody(req)) || '{}'); }
    catch { return json(res, 400, { error: 'bad json' }); }

    const { action, roomId, peerId, maxViewers } = body || {};
    const room = rooms.get(roomId);
    if (!room) return json(res, 404, { error: 'room not found' });

    if (action === 'kick') {
      const ws = room.peers.get(peerId);
      if (!ws) return json(res, 404, { error: 'peer not found' });
      try { ws.send(JSON.stringify({ type: 'kicked', reason: 'admin' })); } catch {}
      room.peers.delete(peerId);
      for (const [, c] of room.peers) {
        if (c.readyState === WebSocket.OPEN) {
          c.send(JSON.stringify({ type: 'peer-left', peerId }));
        }
      }
      setTimeout(() => { try { ws.close(4003, 'kicked'); } catch {} }, 200);
      logEvent('kick', { room: roomId, peerId, role: ws.role });
      if (room.peers.size === 0) rooms.delete(roomId);
      return json(res, 200, { ok: true });
    }

    if (action === 'close-room') {
      const list = [...room.peers.values()];
      room.peers.clear();
      rooms.delete(roomId);
      for (const ws of list) {
        try { ws.send(JSON.stringify({ type: 'kicked', reason: 'room-closed' })); } catch {}
        setTimeout(() => { try { ws.close(4004, 'room-closed'); } catch {} }, 200);
      }
      logEvent('close-room', { room: roomId });
      return json(res, 200, { ok: true });
    }

    if (action === 'set-max-viewers') {
      room.maxViewers = Math.max(1, Math.min(10, Number(maxViewers) || 1));
      for (const [, ws] of room.peers) {
        try { ws.send(JSON.stringify({ type: 'room-updated', maxViewers: room.maxViewers })); } catch {}
      }
      logEvent('set-max-viewers', { room: roomId, maxViewers: room.maxViewers });
      return json(res, 200, { ok: true });
    }

    return json(res, 400, { error: 'unknown action' });
  }

  return json(res, 404, { error: 'not found' });
}

const server = http.createServer(handleHttp);
const wss = new WebSocket.Server({ server });

wss.on('connection', (ws, req) => {
  ws.isAlive = true;
  ws._ip = getClientIp(req);
  ws._connectedAt = Date.now();
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }

    if (m.type === 'join') {
      if (!rateOk(ws._ip)) {
        ws.send(JSON.stringify({ type: 'rate-limited' }));
        return;
      }

      const roomId = String(m.room || 'room1');
      const role = (m.role === 'viewer') ? 'viewer' : 'publisher';

      if (!rooms.has(roomId)) {
        rooms.set(roomId, { peers: new Map(), maxViewers: 1, createdAt: Date.now() });
      }
      const room = rooms.get(roomId);

      const incomingPeerId = (typeof m.peerId === 'string' && m.peerId.length > 0)
        ? m.peerId
        : ('p' + (nextPeerId++) + '_' + Math.random().toString(36).slice(2, 8));

      if (role === 'viewer') {
        let viewers = 0;
        for (const [, x] of room.peers) if (x.role === 'viewer') viewers++;
        if (viewers >= (room.maxViewers || 1)) {
          ws.send(JSON.stringify({ type: 'room-full', max: room.maxViewers || 1 }));
          logEvent('room-full-reject', { room: roomId, peerId: incomingPeerId });
          return;
        }
      }
      if (role === 'publisher' && typeof m.maxViewers === 'number') {
        room.maxViewers = Math.max(1, Math.min(10, m.maxViewers));
      }

      ws.roomId = roomId;
      ws.role = role;
      ws.peerId = incomingPeerId;

      if (room.peers.has(ws.peerId)) {
        const old = room.peers.get(ws.peerId);
        try { old.terminate(); } catch {}
        room.peers.delete(ws.peerId);
      }

      for (const [otherId, other] of room.peers) {
        if (other.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ type: 'peer-joined', peerId: otherId, role: other.role }));
          other.send(JSON.stringify({ type: 'peer-joined', peerId: ws.peerId, role: ws.role }));
        }
      }

      room.peers.set(ws.peerId, ws);
      ws.send(JSON.stringify({ type: 'joined', peerId: ws.peerId, role: ws.role, maxViewers: room.maxViewers }));
      logEvent('join', { room: roomId, peerId: ws.peerId, role });
    }

    if (m.type === 'signal' && ws.roomId) {
      const room = rooms.get(ws.roomId);
      if (!room) return;
      const payload = JSON.stringify({ type: 'signal', from: ws.peerId, to: m.to, data: m.data });
      if (m.to) {
        const target = room.peers.get(m.to);
        if (target && target.readyState === WebSocket.OPEN) target.send(payload);
      } else {
        for (const [, c] of room.peers) {
          if (c !== ws && c.readyState === WebSocket.OPEN) c.send(payload);
        }
      }
    }
  });

  ws.on('close', () => {
    if (!ws.roomId || !ws.peerId) return;
    const room = rooms.get(ws.roomId);
    if (!room) return;
    if (room.peers.get(ws.peerId) === ws) room.peers.delete(ws.peerId);
    for (const [, c] of room.peers) {
      if (c.readyState === WebSocket.OPEN) {
        c.send(JSON.stringify({ type: 'peer-left', peerId: ws.peerId }));
      }
    }
    logEvent('leave', { room: ws.roomId, peerId: ws.peerId, role: ws.role });
    if (room.peers.size === 0) rooms.delete(ws.roomId);
  });
});

setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) { try { ws.terminate(); } catch {} return; }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  });
}, 30_000);

server.listen(PORT, () => {
  console.log('signaling + admin on :' + PORT);
});
