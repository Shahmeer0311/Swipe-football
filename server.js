// Swipe Football ranked server: matchmaking, message relay and Elo.
// Zero dependencies: needs only Node 18+.   Run:  node server.js
// Env: PORT (default 8080), DATA_FILE (default ./players.json), START_ELO (100), K (32)

'use strict';
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const PORT = +process.env.PORT || 8080;
const DATA_FILE = process.env.DATA_FILE || path.join(__dirname, 'players.json');
const START_ELO = +process.env.START_ELO || 100;
const K = +process.env.K || 32;
const MATCH_SECONDS = 60;          // must match MATCH in the game
const MIN_MATCH_MS = process.env.MIN_MATCH_MS !== undefined ? +process.env.MIN_MATCH_MS : 25000;        // a finished result earlier than this is void (unless it is a forfeit)
const REPORT_WAIT_MS = 8000;       // wait this long for the second result report
const MAX_FRAME = 4096;            // bytes per message

// ---------- player store (Elo is kept here, never trusted from the client) ----------
let players = {};
try { players = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8')); } catch (_) {}
let dirty = false;
function saveSoon() { dirty = true; }
setInterval(() => {
  if (!dirty) return;
  dirty = false;
  const tmp = DATA_FILE + '.tmp';
  try { fs.writeFileSync(tmp, JSON.stringify(players)); fs.renameSync(tmp, DATA_FILE); }
  catch (e) { console.error('save failed', e.message); }
}, 5000).unref();

function cleanName(n) {
  return String(n || 'Player').replace(/[^\w \-]/g, '').trim().slice(0, 14) || 'Player';
}
function statsOf(p) {
  return { games: p.games | 0, wins: p.wins | 0, losses: p.losses | 0, draws: p.draws | 0, best: Math.max(p.best | 0, p.elo), form: String(p.form || '') };
}
function newPlayer(name) {
  const id = crypto.randomBytes(8).toString('hex');
  const secret = crypto.randomBytes(16).toString('hex');
  players[id] = { secret, elo: START_ELO, games: 0, wins: 0, losses: 0, draws: 0, best: START_ELO, form: '', name: cleanName(name), t: Date.now() };
  saveSoon();
  return id;
}

// ---------- tiny RFC 6455 WebSocket ----------
class Conn {
  constructor(sock) {
    this.sock = sock; this.buf = Buffer.alloc(0); this.frag = null;
    this.alive = true; this.lastSeen = Date.now();
    this.id = null; this.match = null; this.queued = false; this.role = null;
    this.rate = { t: Date.now(), n: 0 };
    sock.on('data', d => this.onData(d));
    sock.on('close', () => this.onClose());
    sock.on('error', () => this.sock.destroy());
  }
  send(o) { this.frame(0x1, Buffer.from(JSON.stringify(o))); }
  frame(op, payload) {
    if (!this.alive) return;
    const n = payload.length;
    let h;
    if (n < 126) h = Buffer.from([0x80 | op, n]);
    else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x80 | op; h[1] = 126; h.writeUInt16BE(n, 2); }
    else { h = Buffer.alloc(10); h[0] = 0x80 | op; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
    try { this.sock.write(Buffer.concat([h, payload])); } catch (_) {}
  }
  close(code = 1000) {
    if (!this.alive) return;
    const b = Buffer.alloc(2); b.writeUInt16BE(code);
    this.frame(0x8, b);
    this.sock.end();
  }
  onData(d) {
    this.lastSeen = Date.now();
    this.buf = Buffer.concat([this.buf, d]);
    for (;;) {
      const b = this.buf;
      if (b.length < 2) return;
      const fin = !!(b[0] & 0x80), op = b[0] & 0x0f, masked = !!(b[1] & 0x80);
      let len = b[1] & 0x7f, off = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) {
        if (b.length < 10) return;
        const big = b.readBigUInt64BE(2);
        if (big > BigInt(MAX_FRAME)) return this.close(1009);
        len = Number(big); off = 10;
      }
      if (len > MAX_FRAME) return this.close(1009);
      if (!masked) return this.close(1002);
      if (b.length < off + 4 + len) return;
      const mask = b.subarray(off, off + 4);
      const data = Buffer.from(b.subarray(off + 4, off + 4 + len));
      for (let i = 0; i < len; i++) data[i] ^= mask[i & 3];
      this.buf = b.subarray(off + 4 + len);
      if (op === 0x8) return this.close(1000);
      if (op === 0x9) { this.frame(0xA, data); continue; }
      if (op === 0xA) continue;
      if (op === 0x1 || op === 0x0) {
        if (op === 0x1) this.frag = [];
        if (!this.frag) return this.close(1002);
        this.frag.push(data);
        if (fin) { const txt = Buffer.concat(this.frag).toString('utf8'); this.frag = null; this.onText(txt); }
      }
    }
  }
  onText(txt) {
    const now = Date.now();
    if (now - this.rate.t > 1000) this.rate = { t: now, n: 0 };
    if (++this.rate.n > 120) return;           // flood protection (snapshots are ~30/s)
    let m; try { m = JSON.parse(txt); } catch (_) { return; }
    if (m && typeof m === 'object') onMessage(this, m);
  }
  onClose() {
    if (!this.alive) return;
    this.alive = false;
    onDisconnect(this);
  }
}

// ---------- server ----------
const conns = new Set();
const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'content-type': 'application/json', 'access-control-allow-origin': '*' });
    res.end(JSON.stringify({ ok: true, online: conns.size, queue: queue.length, matches: matches.size }));
    return;
  }
  res.writeHead(404); res.end();
});
server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || String(req.headers.upgrade).toLowerCase() !== 'websocket') { sock.destroy(); return; }
  const allowed = (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean);
  if (allowed.length && !allowed.includes(req.headers.origin)) { sock.destroy(); return; }
  if (conns.size >= 5000) { sock.destroy(); return; }
  const acc = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n\r\n');
  sock.setNoDelay(true);
  conns.add(new Conn(sock));
});
// let every client show how many players are online
setInterval(() => { for (const c of conns) if (c.alive && c.id) c.send({ t: 'pop', online: conns.size }); }, 10000).unref();
// keep-alive: drop dead sockets
setInterval(() => {
  const now = Date.now();
  for (const c of conns) {
    if (!c.alive) { conns.delete(c); continue; }
    if (now - c.lastSeen > 35000) { c.sock.destroy(); continue; }
    c.frame(0x9, Buffer.alloc(0));
  }
}, 15000).unref();

// ---------- matchmaking ----------
const queue = [];          // [{c, since}]
const matches = new Map(); // id -> match
let nextMatch = 1;

function enqueue(c, quick) {
  if (c.queued || c.match || !c.id) return;
  c.queued = true;
  queue.push({ c, since: Date.now(), quick: !!quick });
  c.send({ t: 'queued', online: conns.size });
}
function dequeue(c) {
  c.queued = false;
  const i = queue.findIndex(q => q.c === c);
  if (i >= 0) queue.splice(i, 1);
}
// Ranked: closest Elo wins and the allowed gap widens the longer you wait, so nobody waits forever.
// Quick match: casual, first two waiting players are paired (no Elo at stake).
setInterval(() => {
  const now = Date.now();
  queue.sort((a, b) => a.since - b.since);
  const quick = queue.filter(q => q.quick);
  while (quick.length >= 2) {
    const a = quick.shift(), b = quick.shift();
    queue.splice(queue.indexOf(a), 1); queue.splice(queue.indexOf(b), 1);
    startMatch(a.c, b.c, false);
  }
  for (;;) {
    const rk = queue.filter(q => !q.quick);
    let pair = null;
    for (let i = 0; i < rk.length && !pair; i++) {
      const a = rk[i], wait = (now - a.since) / 1000, win = 40 + wait * 25;
      let best = null, bd = Infinity;
      for (let j = 0; j < rk.length; j++) {
        if (j === i) continue;
        const b = rk[j], d = Math.abs(players[a.c.id].elo - players[b.c.id].elo);
        if (d < bd && d <= win + (now - b.since) / 1000 * 25) { bd = d; best = b; }
      }
      if (best) pair = [a, best];
    }
    if (!pair) break;
    queue.splice(queue.indexOf(pair[0]), 1); queue.splice(queue.indexOf(pair[1]), 1);
    startMatch(pair[0].c, pair[1].c, true);
  }
}, 500).unref();

function startMatch(x, y, ranked) {
  const [host, guest] = Math.random() < 0.5 ? [x, y] : [y, x];
  const m = { id: nextMatch++, host, guest, ranked, t0: Date.now(), rep: {}, done: false, timer: null };
  matches.set(m.id, m);
  for (const c of [host, guest]) { c.queued = false; c.match = m; }
  host.role = 'host'; guest.role = 'guest';
  const info = c => ({ name: players[c.id].name, elo: players[c.id].elo });
  host.send({ t: 'match', role: 'host', ranked, opp: info(guest) });
  guest.send({ t: 'match', role: 'guest', ranked, opp: info(host) });
}

// ---------- Elo ----------
function applyElo(m, hs, gs, why) {
  if (m.done) return;
  m.done = true;
  clearTimeout(m.timer);
  matches.delete(m.id);
  const h = players[m.host.id], g = players[m.guest.id];
  const sh = hs > gs ? 1 : hs < gs ? 0 : 0.5;
  const res = s => (s === 1 ? 'win' : s === 0 ? 'loss' : 'draw');
  if (!m.ranked) {                       // casual: no Elo, no record
    m.host.send({ t: 'elo', elo: h.elo, d: 0, result: res(sh), why: why === 'score' ? 'casual' : why, st: statsOf(h) });
    m.guest.send({ t: 'elo', elo: g.elo, d: 0, result: res(1 - sh), why: why === 'score' ? 'casual' : why, st: statsOf(g) });
    m.host.match = m.guest.match = null; m.host.role = m.guest.role = null;
    return;
  }
  const eh = 1 / (1 + Math.pow(10, (g.elo - h.elo) / 400));
  const dh = Math.round(K * (sh - eh)), dg = Math.round(K * ((1 - sh) - (1 - eh)));
  const oh = h.elo, og = g.elo;
  h.elo = Math.max(0, h.elo + dh); g.elo = Math.max(0, g.elo + dg);
  for (const [p, sc] of [[h, sh], [g, 1 - sh]]) {
    p.games++; if (sc === 1) p.wins = (p.wins | 0) + 1; else if (sc === 0) p.losses = (p.losses | 0) + 1; else p.draws = (p.draws | 0) + 1;
    p.best = Math.max(p.best | 0, p.elo);
    p.form = ((sc === 1 ? 'W' : sc === 0 ? 'L' : 'D') + String(p.form || '')).slice(0, 5); // newest first
  }
  saveSoon();
  m.host.send({ t: 'elo', elo: h.elo, d: h.elo - oh, result: res(sh), why, st: statsOf(h) });
  m.guest.send({ t: 'elo', elo: g.elo, d: g.elo - og, result: res(1 - sh), why, st: statsOf(g) });
  m.host.match = m.guest.match = null; m.host.role = m.guest.role = null;
}
function voidMatch(m) {
  if (m.done) return;
  m.done = true; clearTimeout(m.timer); matches.delete(m.id);
  for (const c of [m.host, m.guest]) {
    c.send({ t: 'elo', elo: players[c.id].elo, d: 0, result: 'void', why: 'void', st: statsOf(players[c.id]) });
    c.match = null; c.role = null;
  }
}
const same = (a, b) => a && b && a.hs === b.hs && a.gs === b.gs;
function settle(m) {
  if (m.done) return;
  const { host: a, guest: b } = m.rep;
  if (a && b) {
    if (!same(a, b) || Date.now() - m.t0 < MIN_MATCH_MS) return voidMatch(m);
    return applyElo(m, a.hs, a.gs, 'score');
  }
}
function settleLate(m) { // only one side reported in time: use it
  if (m.done) return;
  const r = m.rep.host || m.rep.guest;
  if (!r || Date.now() - m.t0 < MIN_MATCH_MS) return voidMatch(m);
  applyElo(m, r.hs, r.gs, 'score');
}

function onDisconnect(c) {
  conns.delete(c);
  dequeue(c);
  const m = c.match;
  if (!m || m.done) return;
  const other = c === m.host ? m.guest : m.host;
  const mine = c === m.host ? 'host' : 'guest';
  if (m.rep[mine]) {                       // had already reported: wait for the other report
    if (!m.timer) m.timer = setTimeout(() => settleLate(m), REPORT_WAIT_MS);
    return;
  }
  const oRep = m.rep[mine === 'host' ? 'guest' : 'host'];
  if (oRep) return settleLate(m);          // the other side reported the final score: honour it
  other.send({ t: 'left' });
  // forfeit: leaver loses 1-0
  if (c === m.host) applyElo(m, 0, 1, 'forfeit'); else applyElo(m, 1, 0, 'forfeit');
}

function onMessage(c, m) {
  switch (m.t) {
    case 'hello': {
      let id = typeof m.id === 'string' ? m.id : null;
      const p = id && players[id];
      if (!p || p.secret !== m.secret) id = newPlayer(m.name);
      else p.name = cleanName(m.name || p.name);
      c.id = id;
      // one live connection per player id
      for (const o of conns) if (o !== c && o.id === id) { dequeue(o); o.close(1000); }
      saveSoon();
      c.send({ t: 'welcome', id, secret: players[id].secret, elo: players[id].elo, st: statsOf(players[id]), online: conns.size });
      break;
    }
    case 'find': enqueue(c, !!m.q); break;
    case 'cancel': dequeue(c); c.send({ t: 'idle' }); break;
    case 'r': {                          // relay to the opponent
      const mm = c.match;
      if (!mm || mm.done || typeof m.d !== 'object') return;
      const other = c === mm.host ? mm.guest : mm.host;
      other.send({ t: 'r', d: m.d });
      break;
    }
    case 'res': {                        // final score, reported by both players
      const mm = c.match;
      if (!mm || mm.done) return;
      const hs = Math.max(0, Math.min(99, m.hs | 0)), gs = Math.max(0, Math.min(99, m.gs | 0));
      mm.rep[c === mm.host ? 'host' : 'guest'] = { hs, gs };
      if (mm.rep.host && mm.rep.guest) settle(mm);
      else if (!mm.timer) mm.timer = setTimeout(() => settleLate(mm), REPORT_WAIT_MS);
      break;
    }
    case 'leave': {                      // explicit forfeit
      const mm = c.match;
      if (!mm || mm.done) return;
      const other = c === mm.host ? mm.guest : mm.host;
      other.send({ t: 'left' });
      if (c === mm.host) applyElo(mm, 0, 1, 'forfeit'); else applyElo(mm, 1, 0, 'forfeit');
      break;
    }
  }
}

if (require.main === module) {
  server.listen(PORT, () => console.log('Swipe Football server on :' + PORT));
}
module.exports = { server };
