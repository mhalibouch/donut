const WebSocket = require('ws');
const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });

const rooms = new Map(); // roomId -> Map<peerId, ws>
let nextPeerId = 1;

wss.on('connection', (ws) => {
    ws.on('message', (raw) => {
        let m;
        try { m = JSON.parse(raw); } catch { return; }

        if (m.type === 'join') {
            ws.roomId = m.room;
            ws.role = m.role;
            ws.peerId = m.peerId || ('p' + (nextPeerId++) + '_' + Math.random().toString(36).slice(2, 8));

            if (!rooms.has(m.room)) rooms.set(m.room, new Map());
            const room = rooms.get(m.room);

            // إبلاغ الطرف الجديد بالمتواجدين حالياً، وإبلاغهم به
            room.forEach((other, otherId) => {
                if (other.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify({ type: 'peer-joined', peerId: otherId, role: other.role }));
                    other.send(JSON.stringify({ type: 'peer-joined', peerId: ws.peerId, role: ws.role }));
                }
            });

            room.set(ws.peerId, ws);
            ws.send(JSON.stringify({ type: 'joined', peerId: ws.peerId }));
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
                const target = room.get(m.to);
                if (target && target.readyState === WebSocket.OPEN) target.send(payload);
            } else {
                room.forEach((c) => {
                    if (c !== ws && c.readyState === WebSocket.OPEN) c.send(payload);
                });
            }
        }
    });

    ws.on('close', () => {
        if (!ws.roomId || !ws.peerId) return;
        const room = rooms.get(ws.roomId);
        if (!room) return;

        room.delete(ws.peerId);
        room.forEach((c) => {
            if (c.readyState === WebSocket.OPEN) {
                c.send(JSON.stringify({ type: 'peer-left', peerId: ws.peerId }));
            }
        });

        if (room.size === 0) rooms.delete(ws.roomId);
    });
});

console.log('signaling on :' + PORT);
