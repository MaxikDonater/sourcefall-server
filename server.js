// Sourcefall online server. One room per seed.
// An empty room is destroyed (next visit = new server). "hangout" is never destroyed.
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 8080);
const PERMANENT = 'hangout';
const SAVE_FILE = process.env.SAVE_FILE || path.join(__dirname, 'hangout.json');
const MAX_PLAYERS = 32, MAX_CORPSES = 200, MAX_PROPS = 500, MAX_ROOMS = 500;

const rooms = new Map();
let nextId = 1;
let saveTimer = null;

const newRoom = () => ({ clients: new Map(), corpses: [], props: new Map() });
rooms.set(PERMANENT, newRoom());
try {
  const saved = JSON.parse(fs.readFileSync(SAVE_FILE, 'utf8'));
  if (Array.isArray(saved.corpses)) rooms.get(PERMANENT).corpses = saved.corpses.slice(-MAX_CORPSES);
} catch (e) {
  if (e.code !== 'ENOENT') console.error('hangout save not loaded:', e.message);
}

function saveHangout() {
  clearTimeout(saveTimer);
  saveTimer = null;
  try {
    fs.writeFileSync(SAVE_FILE + '.tmp', JSON.stringify({ corpses: rooms.get(PERMANENT).corpses }));
    fs.renameSync(SAVE_FILE + '.tmp', SAVE_FILE);
  } catch (e) { console.error('hangout save failed:', e.message); }
}

const str = (v, max) => String(v ?? '').slice(0, max);
const num = v => (Number.isFinite(v) ? v : 0);
const vec = v => [0, 1, 2].map(i => num(Array.isArray(v) ? v[i] : 0));
const index = v => Math.max(0, Math.floor(num(v)));

function send(ws, msg) { if (ws.readyState === 1) ws.send(JSON.stringify(msg)); }
function broadcast(room, msg, except) {
  const text = JSON.stringify(msg);
  for (const ws of room.clients.values()) {
    if (ws !== except && ws.readyState === 1) ws.send(text);
  }
}

function cleanCorpse(m) {
  const transform = t => (Array.isArray(t) && t.length === 12 ? t.map(num) : null);
  const d = m.data || {};
  return {
    map: index(m.map),
    data: {
      name: str(d.name, 32), color: str(d.color, 9), pos: vec(d.pos), yaw: num(d.yaw),
      body: transform(d.body), acc: transform(d.acc),
      items: (Array.isArray(d.items) ? d.items : []).slice(0, 12)
        .map(i => ({ kind: index(i && i.kind), t: transform(i && i.t) }))
    }
  };
}

const httpServer = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  const players = [...rooms.values()].reduce((n, r) => n + r.clients.size, 0);
  res.end(`Sourcefall server OK. rooms=${rooms.size} players=${players}\n`);
});
const wss = new WebSocketServer({ server: httpServer, maxPayload: 8192 });

wss.on('connection', ws => {
  const id = nextId++;
  let room = null, key = '', budget = 200;
  ws.alive = true;
  const refill = setInterval(() => { budget = 200; }, 1000);
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});

  ws.on('message', raw => {
    if (--budget < 0) return;
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;

    if (m.t === 'join') {
      if (room) return;
      key = str(m.room, 64).trim();
      if (key.toLowerCase() === PERMANENT) key = PERMANENT;
      if (!key) return ws.close();
      let target = rooms.get(key);
      const fresh = !target;
      if (fresh) {
        if (rooms.size >= MAX_ROOMS) return ws.close(1013, 'server full');
        target = newRoom();
        rooms.set(key, target);
      }
      if (target.clients.size >= MAX_PLAYERS) return ws.close(1013, 'room full');
      room = target;
      room.clients.set(id, ws);
      send(ws, { t: 'welcome', id, fresh, players: room.clients.size });
      for (const c of room.corpses) send(ws, { t: 'corpse', ...c });
      for (const p of room.props.values()) send(ws, p);
      broadcast(room, { t: 'joined' }, ws);
      return;
    }
    if (!room) return;

    if (m.t === 'state') {
      broadcast(room, { t: 'state', id, name: str(m.name, 32), p: vec(m.p), yaw: num(m.yaw), talk: !!m.talk }, ws);
    } else if (m.t === 'chat') {
      broadcast(room, { t: 'chat', name: str(m.name, 32), text: str(m.text, 140) }, ws);
    } else if (m.t === 'prop') {
      const p = { t: 'prop', map: index(m.map), pid: index(m.pid), p: vec(m.p), r: vec(m.r) };
      const k = p.map + ':' + p.pid;
      if (room.props.has(k) || room.props.size < MAX_PROPS) room.props.set(k, p);
      broadcast(room, p, ws);
    } else if (m.t === 'corpse') {
      const c = cleanCorpse(m);
      room.corpses.push(c);
      if (room.corpses.length > MAX_CORPSES) room.corpses.shift();
      broadcast(room, { t: 'corpse', ...c }, ws);
      if (key === PERMANENT && !saveTimer) saveTimer = setTimeout(saveHangout, 2000);
    }
  });

  ws.on('close', () => {
    clearInterval(refill);
    if (!room) return;
    room.clients.delete(id);
    broadcast(room, { t: 'leave', id });
    if (room.clients.size === 0 && key !== PERMANENT) rooms.delete(key);
  });
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 15000);

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, () => { if (saveTimer) saveHangout(); process.exit(0); });
}
httpServer.listen(PORT, () => console.log('Sourcefall server on port ' + PORT));
