const WebSocket = require('ws');
const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });

const rooms = new Map(); // roomId -> { peers: Map<peerId, ws>, maxViewers: number }
let nextPeerId = 1;

// rate limit: max 20 joins/minute per IP
const rateMap = new Map();
const RATE_LIMIT = 20;
const RATE_WINDOW_MS = 60_000;

function rateOk(ip) {
    const now = Date.now();
    const entry = rateMap.get(ip) || { count: 0, ts: now };
    if (now - entry.ts > RATE_WINDOW_MS) { entry.count = 0; entry.ts = now; }
    entry.count++;
    rateMap.set(ip, entry);
    return entry.count <= RATE_LIMIT;
}

function getIp(ws) {
    try { return ws._socket.remoteAddress || 'unknown'; } catch { return 'unknown'; }
}

wss.on('connection', (ws) => {
    ws.isAlive = true;
    ws.on('pong', () => { ws.isAlive = true; });

    ws.on('message', (raw) => {
        let m;
        try { m = JSON.parse(raw); } catch { return; }

        if (m.type === 'join') {
            if (!rateOk(getIp(ws))) {
                ws.send(JSON.stringify({ type: 'rate-limited' }));
                return;
            }

            const roomId = String(m.room || 'room1');
            const role = (m.role === 'viewer') ? 'viewer' : 'publisher';

            if (!rooms.has(roomId)) {
                rooms.set(roomId, { peers: new Map(), maxViewers: 1 });
            }
            const room = rooms.get(roomId);

            const incomingPeerId = (typeof m.peerId === 'string' && m.peerId.length > 0)
                ? m.peerId
                : ('p' + (nextPeerId++) + '_' + Math.random().toString(36).slice(2, 8));

            if (role === 'viewer') {
                const viewers = [...room.peers.values()].filter(x => x.role === 'viewer').length;
                if (viewers >= (room.maxViewers || 1)) {
                    ws.send(JSON.stringify({ type: 'room-full', max: room.maxViewers || 1 }));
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

            room.peers.forEach((other, otherId) => {
                if (other.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify({ type: 'peer-joined', peerId: otherId, role: other.role }));
                    other.send(JSON.stringify({ type: 'peer-joined', peerId: ws.peerId, role: ws.role }));
                }
            });

            room.peers.set(ws.peerId, ws);
            ws.send(JSON.stringify({ type: 'joined', peerId: ws.peerId, role: ws.role, maxViewers: room.maxViewers }));
        }

        if (m.type === 'signal' && ws.roomId) {
            const room = rooms.get(ws.roomId);
            if (!room) return;

            const payload = JSON.stringify({
                type: 'signal',
                from: ws.peerId,
                to: m.to,
                data: m.data
            });

            if (m.to) {
                const target = room.peers.get(m.to);
                if (target && target.readyState === WebSocket.OPEN) target.send(payload);
            } else {
                room.peers.forEach((c) => {
                    if (c !== ws && c.readyState === WebSocket.OPEN) c.send(payload);
                });
            }
        }
    });

    ws.on('close', () => {
        if (!ws.roomId || !ws.peerId) return;
        const room = rooms.get(ws.roomId);
        if (!room) return;

        if (room.peers.get(ws.peerId) === ws) room.peers.delete(ws.peerId);

        room.peers.forEach((c) => {
            if (c.readyState === WebSocket.OPEN) {
                c.send(JSON.stringify({ type: 'peer-left', peerId: ws.peerId }));
            }
        });

        if (room.peers.size === 0) rooms.delete(ws.roomId);
    });
});

// heartbeat: drop dead connections every 30s
setInterval(() => {
    wss.clients.forEach((ws) => {
        if (ws.isAlive === false) {
            try { ws.terminate(); } catch {}
            return;
        }
        ws.isAlive = false;
        try { ws.ping(); } catch {}
    });
}, 30_000);

console.log('signaling on :' + PORT);
