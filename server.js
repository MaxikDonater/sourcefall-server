// Sourcefall online server. One room per seed.
// An empty room is destroyed (next visit = new server). "hangout" is never destroyed.
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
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

// GameBanana "Half-Life 2 > Maps": ids of maps with a zip of 30 MB or less.
// The files are not stored here, players download them from GameBanana.
const GB_API = 'https://gamebanana.com/apiv11/Mod/';
const GB_FILE = path.join(__dirname, 'gb_catalog.json');
const GB_MAX_ZIP = 30 * 1024 * 1024;
let GB = [];
try { GB = JSON.parse(fs.readFileSync(GB_FILE, 'utf8')); } catch (e) { /* first start */ }

const pause = ms => new Promise(r => setTimeout(r, ms));
async function gbJson(url) {
  await pause(700); // be gentle with GameBanana
  const r = await fetch(GB_API + url, { headers: { 'User-Agent': 'Sourcefall' }, signal: AbortSignal.timeout(20000) });
  if (!r.ok) throw new Error('HTTP ' + r.status);
  return r.json();
}
// 5172 = Half-Life 2 > Maps, 5305 = Garry's Mod > Maps. Gamemode maps that make no sense here are skipped.
const GB_CATEGORIES = [5172, 5305];
const GB_PER_CATEGORY = 250;
const GB_SKIP = /bhop|surf|deathrun|kz_|aim_|minigame|jail|cinema|tiny|arena/i;
async function crawlGb() {
  const known = new Set(GB);
  for (const category of GB_CATEGORIES) {
    let got = 0;
    for (let page = 1; page <= 250 && got < GB_PER_CATEGORY; page++) {
      try {
        const list = await gbJson(`Index?_nPage=${page}&_nPerpage=15&_aFilters%5BGeneric_Category%5D=${category}`);
        if (!list._aRecords?.length) break;
        for (const rec of list._aRecords) {
          const id = rec._idRow;
          const root = rec._aRootCategory?._sName;
          if (!id || known.has(id) || GB_SKIP.test(rec._sName || '') || (root && !/map/i.test(root))) continue;
          const info = await gbJson(`${id}/DownloadPage`);
          const ok = (info._aFiles || []).some(f => /\.zip$/i.test(f._sFile) && f._nFilesize <= GB_MAX_ZIP);
          if (ok) { known.add(id); GB.push(id); got++; }
        }
        fs.writeFileSync(GB_FILE, JSON.stringify(GB));
        console.log(`GameBanana catalog ${category}: page ${page}, ${GB.length} maps`);
      } catch (e) { console.error('GameBanana', category, page, e.message); }
    }
  }
}
crawlGb();

const rooms = new Map();
// Map shuffle of a room: the same for everyone inside while the room is alive.
// A new visit (nobody inside) always gets a NEW salt, so the same seed gives other maps every time.
// The salt lives inside the room object: it cannot outlive the room or leak to the next visit.
function newInfo() {
  // The map list is frozen per room, so everyone inside builds from the same one.
  return { salt: crypto.randomBytes(6).toString('hex'), maps: MAPS.slice(), gb: GB.slice() };
}
const roomKey = text => { const k = str(text, 64).trim(); return k.toLowerCase() === PERMANENT ? PERMANENT : k; };
const hasLive = r => [...r.clients.values()].some(c => c.readyState === 1);
function liveInfo(key) {
  const r = rooms.get(key);
  return r && r.info && (key === PERMANENT || hasLive(r)) ? r.info : null;
}
// The same installation (cid) can only be connected once: an older connection is a ghost
// (the player left a few seconds ago) and is dropped at once, so it cannot keep the old
// room, the old map salt or the nickname alive.
function dropGhosts(ws, cid) {
  ws.cid = str(cid, 40);
  if (!ws.cid) return;
  for (const o of wss.clients) if (o !== ws && o.cid === ws.cid) o.terminate();
}
// Opt-in (SHARE_MAPS=1): players' downloaded GameBanana maps join the shared list.
function addMaps(have) {
  if (process.env.SHARE_MAPS !== '1' || !Array.isArray(have)) return;
  for (const name of have.slice(0, 60)) {
    if (MAPS.length >= 60) return;
    if (/^gb_\d{1,9}_[a-z0-9_.\-]{1,60}\.bsp$/.test(name) && !MAPS.includes(name)) MAPS.push(name);
  }
}
let nextId = 1;
let saveTimer = null;

// ent = the room's single Interloper/VRAD: { kind, target } where target is the id of the player it hunts.
const newRoom = () => ({ clients: new Map(), corpses: [], props: new Map(), ent: null, rolls: new Map(), info: null });
const totalPlayers = () => [...rooms.values()].reduce((n, r) => n + r.clients.size, 0);
rooms.set(PERMANENT, newRoom());
rooms.get(PERMANENT).info = newInfo(); // hangout never changes while the server runs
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

// Nicknames are unique inside one room (a different seed is a different world). A taken one gets a number.
const plain = s => String(s).replace(/\[\s*dev\s*\]/gi, '').trim();
function claimNick(ws, raw) {
  const dev = /\[\s*dev\s*\]/i.test(raw);
  let base = plain(raw).slice(0, 24) || 'Unnamed';
  if (/^(server|сервер)$/i.test(base)) base = 'Unnamed';
  const taken = n => [...wss.clients].some(o => o !== ws && o.readyState === 1 && o.roomKey === ws.roomKey && o.nick && o.nick.toLowerCase() === n.toLowerCase());
  let nick = base;
  for (let i = 2; taken(nick); i++) nick = base.slice(0, 20) + '_' + i;
  ws.nick = nick;
  if (nick !== plain(raw) && plain(raw)) send(ws, { t: 'nick', name: nick });
  return (dev ? '[DEV] ' : '') + nick;
}

// Last chat messages, shown on the /admin page (kept in memory only).
const chatLog = [];
// The log is wiped every day at CLEAR_HOUR (Kyiv time by default).
const LOG_TZ = process.env.LOG_TZ || 'Europe/Kiev';
const CLEAR_HOUR = Number(process.env.CLEAR_HOUR || 12);
const clock = new Intl.DateTimeFormat('en-GB', { timeZone: LOG_TZ, hourCycle: 'h23', hour: '2-digit', minute: '2-digit', second: '2-digit' });
// The calendar day of "CLEAR_HOUR ago": it changes exactly at CLEAR_HOUR.
const day = new Intl.DateTimeFormat('en-CA', { timeZone: LOG_TZ });
const logPeriod = () => day.format(Date.now() - CLEAR_HOUR * 3600000);
let period = logPeriod();
function expireLog() {
  const now = logPeriod();
  if (now !== period) { period = now; chatLog.length = 0; }
}
function logChat(room, name, text) {
  expireLog();
  const line = `${clock.format(Date.now())} [${room}] ${name}: ${text}`.replace(/[\r\n]+/g, ' ');
  console.log(line);
  chatLog.push(line);
  if (chatLog.length > 200) chatLog.shift();
}

const ADMIN_PAGE = `<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Sourcefall admin</title><body style="font-family:monospace;padding:12px">
<input id="k" type="password" placeholder="пароль"><br><br>
<input id="t" maxlength="140" placeholder="сообщение всем" style="width:70%"> <button id="b">Отправить</button>
<pre id="log" style="white-space:pre-wrap"></pre>
<script>
const el = id => document.getElementById(id);
async function call(text) {
  if (!el('k').value) return;
  const r = await fetch('/admin/api', { method: 'POST', body: JSON.stringify({ key: el('k').value, text }) });
  el('log').textContent = await r.text();
}
function go() { const v = el('t').value.trim(); if (v) { call(v); el('t').value = ''; } }
el('b').onclick = go;
el('t').onkeydown = e => { if (e.key === 'Enter') go(); };
setInterval(() => call(''), 3000);
</script>`;

const adminFails = new Map(); // ip -> { n, until }
function admin(req, res) {
  const reply = (code, body, type = 'text/plain') => { res.writeHead(code, { 'Content-Type': type + '; charset=utf-8' }); res.end(body); };
  if (req.method === 'GET' && req.url === '/admin') return reply(200, ADMIN_PAGE, 'text/html');
  let body = '';
  req.on('data', d => { body += d; if (body.length > 2000) req.destroy(); });
  req.on('end', () => {
    let m;
    try { m = JSON.parse(body) || {}; } catch { return reply(400, 'bad request'); }
    const hash = s => crypto.createHash('sha256').update(String(s)).digest();
    const key = process.env.ADMIN_KEY;
    if (!key) return reply(403, 'Задай переменную ADMIN_KEY в Render (Environment).');
    const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
    const f = adminFails.get(ip) || { n: 0, until: 0 };
    if (Date.now() < f.until) return reply(429, 'Слишком много попыток, подожди минуту');
    if (!crypto.timingSafeEqual(hash(m.key), hash(key))) {
      if (++f.n >= 5) { f.n = 0; f.until = Date.now() + 60000; }
      adminFails.set(ip, f);
      return reply(403, 'Неверный пароль');
    }
    adminFails.delete(ip);
    const text = str(m.text, 140).trim();
    if (text) {
      for (const room of rooms.values()) broadcast(room, { t: 'chat', name: 'Сервер', text });
      logChat('все', 'Сервер', text);
    }
    expireLog();
    reply(200, chatLog.slice().reverse().join('\n'));
  });
}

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
  if (req.url === '/admin' || req.url === '/admin/api') return admin(req, res);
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
    if (m.t === 'styles_req') {
      addMaps(m.have);
      // Room alive: its salt. Otherwise a fresh one, kept on this connection and used if it creates the room.
      dropGhosts(ws, m.cid);
      const live = liveInfo(roomKey(m.room));
      ws.pending = live ? null : newInfo();
      const info = live || ws.pending;
      return send(ws, { t: 'styles', list: STYLES, maps: info.maps, gb: info.gb, salt: info.salt });
    }

    if (m.t === 'join') {
      if (room) return;
      key = roomKey(m.room);
      dropGhosts(ws, m.cid);
      ws.roomKey = key;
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
      if (!target.info || (key !== PERMANENT && !hasLive(target))) {
        // First player of a new room: keep the salt his client already built its maps from.
        target.info = ws.pending || newInfo();
      }
      room = target;
      room.clients.set(id, ws);
      ws.look = null;
      ws.dead = false;
      if (m.name) claimNick(ws, str(m.name, 32));
      send(ws, { t: 'welcome', id, fresh, players: room.clients.size });
      ws.pending = null;
      send(ws, { t: 'styles', list: STYLES, maps: room.info.maps, gb: room.info.gb, salt: room.info.salt });
      for (const c of room.corpses) send(ws, { t: 'corpse', ...c });
      for (const p of room.props.values()) send(ws, p);
      for (const [pid, other] of room.clients) {
        if (pid !== id && other.look && !other.dead) send(ws, { t: 'look', id: pid, ...other.look });
      }
      logChat(key, '*', `${ws.nick || 'Unnamed'} зашёл (${room.clients.size} в комнате)`);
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
      ws.look.name = claimNick(ws, ws.look.name);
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
      if (kind !== 'interloper') broadcast(room, { t: 'ent_spawn', kind }); // VRAD warns at once; the Interloper warns when it wakes (ent_wake)
    } else if (m.t === 'ent_wake') {
      if (room.ent && room.ent.target === id && room.ent.kind === 'interloper') broadcast(room, { t: 'ent_spawn', kind: room.ent.kind });
    } else if (m.t === 'ent_end') {
      if (room.ent && room.ent.target === id) { room.ent = null; broadcast(room, { t: 'ent_end' }, ws); }
    } else if (m.t === 'ent') {
      if (room.ent && room.ent.target === id) {
        room.ent.last = vec(m.p);
        broadcast(room, { t: 'ent', k: room.ent.kind, p: room.ent.last, r: vec(m.r) }, ws);
      }
    } else if (m.t === 'chat') {
      const name = claimNick(ws, str(m.name, 32));
      const text = str(m.text, 140);
      logChat(key, name, text);
      broadcast(room, { t: 'chat', name, text }, ws);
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
    logChat(key, '*', `${ws.nick || 'Unnamed'} вышел (${room.clients.size} в комнате)`);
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
