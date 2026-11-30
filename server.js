const { WebSocketServer } = require('ws');
const wss = new WebSocketServer({ port: process.env.PORT || 8080 });
const rooms = new Map();
const bc = (r, obj) => { const s = JSON.stringify(obj); for (const c of rooms.get(r) || []) if (c.readyState === 1) c.send(s); };
const sendPeers = r => bc(r, { t: 'peers', list: [...(rooms.get(r) || [])].map(c => c.peer) });
wss.on('connection', ws => {
  ws.on('message', raw => {
    if (raw.length > 20000) return;
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === 'join' && typeof m.room === 'string' && !ws.room) {
      ws.room = m.room.slice(0, 48); ws.peer = String(m.peer).slice(0, 24);
      if (!rooms.has(ws.room)) rooms.set(ws.room, new Set());
      rooms.get(ws.room).add(ws); sendPeers(ws.room);
    } else if (m.t === 'emit' && ws.room && typeof m.topic === 'string') {
      bc(ws.room, { t: 'emit', topic: m.topic.slice(0, 48), data: m.data, peer: ws.peer });
    }
  });
  ws.on('close', () => {
    const s = rooms.get(ws.room); if (!s) return;
    s.delete(ws); if (!s.size) rooms.delete(ws.room); else sendPeers(ws.room);
  });
});
console.log('Сервер запущен на порту', process.env.PORT || 8080);
