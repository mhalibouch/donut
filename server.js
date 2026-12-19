const WebSocket = require('ws');
const wss = new WebSocket.Server({ port: 8080 });
const rooms = new Map();

wss.on('connection', (ws) => {
    ws.on('message', (raw) => {
        let m;
        try { m = JSON.parse(raw); } catch { return; }

        if (m.type === 'join') {
            ws.roomId = m.room;
            ws.role   = m.role;
            if (!rooms.has(m.room)) rooms.set(m.room, new Set());
            const room = rooms.get(m.room);
            room.forEach(c => {
                if (c !== ws && c.readyState === WebSocket.OPEN) {
                    c.send(JSON.stringify({ type: 'peer-joined', role: m.role }));
                    ws.send(JSON.stringify({ type: 'peer-joined', role: c.role }));
                }
            });
            room.add(ws);
        }

        if (m.type === 'signal' && ws.roomId) {
            const room = rooms.get(ws.roomId);
            if (!room) return;
            room.forEach(c => {
                if (c !== ws && c.readyState === WebSocket.OPEN) {
                    c.send(JSON.stringify({ type: 'signal', data: m.data }));
                }
            });
        }
    });

    ws.on('close', () => {
        if (!ws.roomId) return;
        const room = rooms.get(ws.roomId);
        if (!room) return;
        room.delete(ws);
        room.forEach(c => {
            if (c.readyState === WebSocket.OPEN)
                c.send(JSON.stringify({ type: 'peer-left' }));
        });
        if (room.size === 0) rooms.delete(ws.roomId);
    });
});
console.log('signaling on :8080');
