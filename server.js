// Patang Raja game server: serves public/index.html and relays rooms over WebSocket.
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAXP = 4;            // max players in a named room
const LOBBY = '~lobby';    // everyone connected is here (online list + invites)
const rooms = new Map();   // name -> Map(peerId -> conn)
const dirty = new Set();
let counter = 0;

const server = http.createServer((req, res) => {
  const u = (req.url || '/').split('?')[0];
  if (u === '/' || u === '/index.html') {
    const send = (err, buf) => {
      if (err) {
        if (send.tried) { res.writeHead(500); res.end('index.html is missing'); return; }
        send.tried = true;
        fs.readFile(path.join(__dirname, 'index.html'), send); // fallback: same folder as server.js
        return;
      }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(buf);
    };
    fs.readFile(path.join(__dirname, 'public', 'index.html'), send);
  } else if (u === '/health') {
    res.writeHead(200); res.end('ok');
  } else {
    res.writeHead(404); res.end('Not found');
  }
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 4096 });
const okRoom = s => typeof s === 'string' && /^[a-z0-9~][a-z0-9_.~-]{0,47}$/.test(s);
const okTopic = s => typeof s === 'string' && /^[a-z][a-z0-9_.-]{0,47}$/.test(s);
const put = (c, o) => { if (c.ws.readyState === 1) c.ws.send(JSON.stringify(o)); };

function drop(c, name) {
  const r = rooms.get(name);
  c.rooms.delete(name);
  if (!r) return;
  r.delete(c.peer);
  if (!r.size) rooms.delete(name); else dirty.add(name);
}

function mergePresence(pr, patch) {
  for (const k of Object.keys(patch).slice(0, 16)) {
    if (!/^[a-zA-Z_][a-zA-Z0-9_]{0,15}$/.test(k)) continue;
    const v = patch[k];
    if (v === null) delete pr[k];
    else if (typeof v === 'boolean' || (typeof v === 'number' && isFinite(v))) pr[k] = v;
    else if (typeof v === 'string') pr[k] = v.slice(0, 64);
  }
}

wss.on('connection', ws => {
  const c = { ws, peer: 'p' + (++counter).toString(36) + Math.random().toString(36).slice(2, 6),
              by: '', rooms: new Map(), tok: 60, last: Date.now(), alive: true };
  ws.c = c;
  ws.on('pong', () => { c.alive = true; });
  ws.on('message', raw => {
    const now = Date.now();                       // simple rate limit: ~40 msgs/s, burst 80
    c.tok = Math.min(80, c.tok + (now - c.last) / 1000 * 40); c.last = now;
    if (c.tok < 1) return; c.tok -= 1;
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'hi') {
      c.by = String(m.id || '').replace(/[^a-z0-9]/gi, '').slice(0, 40);
      put(c, { t: 'welcome', peer: c.peer });
      return;
    }
    if (!okRoom(m.room)) return;
    if (m.t === 'join') {
      if (!c.rooms.has(m.room)) {
        let r = rooms.get(m.room);
        if (c.rooms.size >= 3 || (m.room !== LOBBY && r && r.size >= MAXP)) {
          put(c, { t: 'joined', room: m.room, ok: false, reason: 'full' }); return;
        }
        if (!r) { r = new Map(); rooms.set(m.room, r); }
        r.set(c.peer, c); c.rooms.set(m.room, {});
      }
      if (m.p && typeof m.p === 'object') mergePresence(c.rooms.get(m.room), m.p);
      put(c, { t: 'joined', room: m.room, ok: true });
      dirty.add(m.room);
    } else if (m.t === 'leave') {
      drop(c, m.room);
    } else if (m.t === 'pres') {
      const pr = c.rooms.get(m.room);
      if (pr && m.p && typeof m.p === 'object') { mergePresence(pr, m.p); dirty.add(m.room); }
    } else if (m.t === 'emit') {
      const r = rooms.get(m.room);
      if (!r || !c.rooms.has(m.room) || !okTopic(m.topic)) return;
      if (JSON.stringify(m.data === undefined ? null : m.data).length > 512) return;
      for (const o of r.values()) put(o, { t: 'msg', room: m.room, topic: m.topic, data: m.data, peer: c.peer, by: c.by });
    }
  });
  ws.on('close', () => { for (const name of [...c.rooms.keys()]) drop(c, name); });
  ws.on('error', () => {});
});

// Send each changed room's full peer list ~16 times a second.
setInterval(() => {
  for (const name of dirty) {
    const r = rooms.get(name); if (!r) continue;
    const list = [...r.values()].slice(0, 150).map(o => ({ peer: o.peer, by: o.by, presence: o.rooms.get(name) || {} }));
    for (const o of r.values()) put(o, { t: 'peers', room: name, list });
  }
  dirty.clear();
}, 60);

// Drop dead connections.
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.c.alive) { ws.terminate(); continue; }
    ws.c.alive = false; try { ws.ping(); } catch (e) {}
  }
}, 30000);

server.listen(PORT, () => console.log('Patang Raja server on http://localhost:' + PORT));
