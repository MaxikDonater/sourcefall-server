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
// MAX_PLAYERS is the limit for the whole host (all rooms together). Override with the MAX_PLAYERS env var on Render.
const MAX_PLAYERS = Number(process.env.MAX_PLAYERS || 32);
const MAX_CORPSES = 200, MAX_PROPS = 500, MAX_ROOMS = 500;
const SOUNDS = new Set(['flash', 'death', 'hurt']);
const ENTITIES = new Set(['interloper', 'vrad']);

// Map styles shared by all players (made by tools/make_styles.gd).
let STYLES = [];
try { STYLES = JSON.parse(fs.readFileSync(path.join(__dirname, 'styles.json'), 'utf8')); }
catch (e) { console.error('styles.json not loaded:', e.message); }
const ENTITY_CHANCE = 0.7;
// Real downloaded maps (files ship inside the game, in res://maps_rp).
let MAPS = [];
try { MAPS = JSON.parse(fs.readFileSync(path.join(__dirname, 'maps.json'), 'utf8')); }
catch (e) { console.error('maps.json not loaded:', e.message); }

const rooms = new Map();
let nextId = 1;
let saveTimer = null;

// ent = the room's single Interloper/VRAD: { kind, target } where target is the id of the player it hunts.
const newRoom = () => ({ clients: new Map(), corpses: [], props: new Map(), ent: null, rolls: new Map() });
const totalPlayers = () => [...rooms.values()].reduce((n, r) => n + r.clients.size, 0);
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

// Moves the entity to another living player of the room, or removes it when nobody is left.
function reassignEntity(room) {
  if (!room.ent) return;
  const alive = [...room.clients.entries()].filter(([, ws]) => !ws.dead);
  if (alive.length === 0) {
    room.ent = null;
    broadcast(room, { t: 'ent_end' });
    return;
  }
  // The nearest living player becomes the next target.
  const from = room.ent.last;
  const dist = ws => (from && ws.pos ? Math.hypot(...ws.pos.map((v, i) => v - from[i])) : Infinity);
  const [id, ws] = alive.reduce((best, cur) => (dist(cur[1]) < dist(best[1]) ? cur : best));
  room.ent.target = id;
  // p = where the entity was, so the new owner's entity continues from there instead of respawning.
  send(ws, { t: 'ent_own', kind: room.ent.kind, p: room.ent.last || null });
}

function cleanLook(m) {
  const hats = (Array.isArray(m.hats) ? m.hats : []).slice(0, 12).map(index).filter(h => h > 0);
  return { name: str(m.name, 32), color: str(m.color, 9), hats };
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
  const players = totalPlayers();
  res.end(`Sourcefall server OK. rooms=${rooms.size} players=${players}/${MAX_PLAYERS}\n`);
});
const wss = new WebSocketServer({ server: httpServer, maxPayload: 8192 });

wss.on('connection', ws => {
  const id = nextId++;
  let room = null, key = '', budget = 400;
  ws.alive = true;
  const refill = setInterval(() => { budget = 400; }, 1000);
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});

  ws.on('message', raw => {
    if (--budget < 0) return;
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'ping') return send(ws, { t: 'pong', c: num(m.c) });

    // Sent during loading: the styles only, without entering the room.
    if (m.t === 'styles_req') return send(ws, { t: 'styles', list: STYLES, maps: MAPS });

    if (m.t === 'join') {
      if (room) return;
      key = str(m.room, 64).trim();
      if (key.toLowerCase() === PERMANENT) key = PERMANENT;
      if (!key) return ws.close();
      let target = rooms.get(key);
      const fresh = !target;
      // Tell the client WHY it is refused so the game can show a message, then close.
      const refuse = reason => { send(ws, { t: 'full', reason }); setTimeout(() => ws.close(1013, reason), 200); };
      if (totalPlayers() >= MAX_PLAYERS) return refuse('players');
      if (fresh) {
        if (rooms.size >= MAX_ROOMS) return refuse('rooms');
        target = newRoom();
        rooms.set(key, target);
      }
      room = target;
      room.clients.set(id, ws);
      ws.look = null;
      ws.dead = false;
      send(ws, { t: 'welcome', id, fresh, players: room.clients.size });
      send(ws, { t: 'styles', list: STYLES, maps: MAPS });
      for (const c of room.corpses) send(ws, { t: 'corpse', ...c });
      for (const p of room.props.values()) send(ws, p);
      for (const [pid, other] of room.clients) {
        if (pid !== id && other.look && !other.dead) send(ws, { t: 'look', id: pid, ...other.look });
      }
      broadcast(room, { t: 'joined' }, ws);
      return;
    }
    if (!room) return;

    if (m.t === 'state') {
      if (ws.dead) return; // a dead player must not reappear as a live one
      ws.pos = vec(m.p);
      broadcast(room, { t: 'state', id, p: vec(m.p), yaw: num(m.yaw), pit: num(m.pit), talk: !!m.talk, fl: !!m.fl, cr: Math.max(0, Math.min(1, num(m.cr))) }, ws);
    } else if (m.t === 'look') {
      ws.look = cleanLook(m);
      broadcast(room, { t: 'look', id, ...ws.look }, ws);
    } else if (m.t === 'look_req') {
      // A client has a player without a look: replay everybody's look to it.
      for (const [pid, other] of room.clients) {
        if (pid !== id && other.look && !other.dead) send(ws, { t: 'look', id: pid, ...other.look });
      }
    } else if (m.t === 'vc') {
      // Voice chunk (base64 16-bit PCM, 16 kHz mono). Relayed to the room, never stored.
      if (typeof m.d === 'string' && m.d.length <= 4000 && !ws.dead) broadcast(room, { t: 'vc', id, d: m.d }, ws);
    } else if (m.t === 'snd') {
      if (SOUNDS.has(m.k)) broadcast(room, { t: 'snd', id, k: m.k, p: vec(m.p) }, ws);
    } else if (m.t === 'dead') {
      // Killed by the Interloper (corpse is sent separately) or caught by VRAD.
      if (ws.dead) return;
      ws.dead = true;
      broadcast(room, { t: 'dead', id }, ws);
      if (room.ent && room.ent.target === id) reassignEntity(room);
    } else if (m.t === 'ent_req') {
      // A client rolled an encounter on its map. Only one entity may exist in the room.
      // The SERVER rolls the encounter once per map, so it is the same for everyone.
      const map = index(m.map);
      if (!room.rolls.has(map)) {
        const kinds = [...ENTITIES];
        room.rolls.set(map, Math.random() < ENTITY_CHANCE ? kinds[Math.floor(Math.random() * kinds.length)] : null);
      }
      const kind = room.rolls.get(map);
      if (!kind || room.ent || ws.dead) return send(ws, { t: 'ent_deny' });
      room.ent = { kind, target: id };
      send(ws, { t: 'ent_own', kind });
      broadcast(room, { t: 'ent_spawn', kind }); // everybody hears the warning
    } else if (m.t === 'ent_end') {
      if (room.ent && room.ent.target === id) { room.ent = null; broadcast(room, { t: 'ent_end' }, ws); }
    } else if (m.t === 'ent') {
      if (room.ent && room.ent.target === id) {
        room.ent.last = vec(m.p);
        broadcast(room, { t: 'ent', k: room.ent.kind, p: room.ent.last, r: vec(m.r) }, ws);
      }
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
    if (room.ent && room.ent.target === id) reassignEntity(room);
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
