'use strict';
/*
 * The Smash: Origin [BETA] — server kecil (tanpa dependensi, cukup Node 18+):  node server.js
 * Tugasnya HANYA menghubungkan pemain ke mode WebRTC:
 *   /peerjs  isyarat (signaling) serasi PeerJS untuk kode bilik 8 digit
 *   /mm      matchmaking (cari lawan) + perantara SDP supaya chat global tersambung P2P
 * Data permainan dan pesan chat TIDAK lewat server ini.
 * Opsional: taruh game sebagai index.html di sebelah file ini -> dibuka dari alamat server yang sama (SERVER_URL otomatis).
 * Env: PORT (default 8080), ORIGINS (opsional, daftar origin dipisah koma), GAME_FILE (path HTML lain)
 */
const http = require('http'), crypto = require('crypto'), fs = require('fs'), path = require('path');
const GAME = process.env.GAME_FILE || path.join(__dirname, 'index.html'); // HTML game disajikan di '/' bila ada (jadi alamat server otomatis sama)
const PORT = +process.env.PORT || 8080;
const ORIGINS = (process.env.ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean);
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11', J = JSON.stringify;

// ---------- WebSocket minimal (RFC 6455: teks, ping/pong, close) ----------
class Sock {
  constructor(s, q) { this.s = s; this.q = q; this.buf = Buffer.alloc(0); this.parts = []; this.alive = true; this.open = true; this.n = 0; this.t0 = Date.now();
    this.onmessage = null; this.onclose = null;
    s.on('data', d => this.data(d)); s.on('close', () => this.end()); s.on('error', () => this.end()); s.setNoDelay(true); }
  data(d) {
    this.buf = Buffer.concat([this.buf, d]); if (this.buf.length > 200000) return this.kill();
    for (;;) {
      const b = this.buf; if (b.length < 2) return;
      let len = b[1] & 127, o = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); o = 4; }
      else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); o = 10; }
      if (!(b[1] & 128) || len > 65536) return this.kill();
      if (b.length < o + 4 + len) return;
      const mask = b.subarray(o, o + 4), p = Buffer.from(b.subarray(o + 4, o + 4 + len));
      for (let i = 0; i < len; i++) p[i] ^= mask[i & 3];
      this.buf = b.subarray(o + 4 + len);
      const op = b[0] & 15, fin = b[0] & 128; this.alive = true;
      if (op === 8) return this.kill();
      if (op === 9) { this.frame(10, p); continue; }
      if (op === 10) continue;
      if (op === 0 || op === 1) {
        if (op === 1) this.parts = []; this.parts.push(p);
        if (fin) { const t = Buffer.concat(this.parts).toString('utf8'); this.parts = []; if (this.rate() && this.onmessage) this.onmessage(t); }
      }
    }
  }
  rate() { const n = Date.now(); if (n - this.t0 > 10000) { this.t0 = n; this.n = 0; } return ++this.n <= 150 || (this.kill(), false); }
  frame(op, p) {
    if (!this.open) return; const l = p.length; let h;
    if (l < 126) h = Buffer.from([0x80 | op, l]); else if (l < 65536) { h = Buffer.alloc(4); h[0] = 0x80 | op; h[1] = 126; h.writeUInt16BE(l, 2); }
    else { h = Buffer.alloc(10); h[0] = 0x80 | op; h[1] = 127; h.writeBigUInt64BE(BigInt(l), 2); }
    try { this.s.write(Buffer.concat([h, p])); } catch (e) {}
  }
  send(t) { this.frame(1, Buffer.from(typeof t === 'string' ? t : J(t))); }
  close() { this.frame(8, Buffer.alloc(0)); setTimeout(() => this.kill(), 50); }
  kill() { try { this.s.destroy(); } catch (e) {} this.end(); }
  end() { if (!this.open) return; this.open = false; this.alive = false; if (this.onclose) this.onclose(); }
}

// ---------- /peerjs : isyarat serasi PeerJS ----------
const peerjs = new Map();
function onPeerjs(s) {
  const id = s.q.get('id') || '', tok = s.q.get('token') || '';
  if (!id || id.length > 64) { s.send({ type: 'ERROR', payload: { msg: 'bad id' } }); return s.close(); }
  const ex = peerjs.get(id);
  if (ex && ex.tok !== tok) { s.send({ type: 'ID-TAKEN', payload: { msg: 'ID is taken' } }); return s.close(); }
  if (ex) ex.s.kill();
  peerjs.set(id, { s, tok }); s.send({ type: 'OPEN' });
  s.onmessage = t => {
    let m; try { m = JSON.parse(t); } catch (e) { return; }
    if (!m || typeof m.type !== 'string' || m.type === 'HEARTBEAT') return;
    if (!['OFFER', 'ANSWER', 'CANDIDATE', 'LEAVE'].includes(m.type) || typeof m.dst !== 'string') return;
    const d = peerjs.get(m.dst);
    if (d) d.s.send({ type: m.type, src: id, dst: m.dst, payload: m.payload });
    else if (m.type !== 'LEAVE') s.send({ type: 'EXPIRE', src: m.dst, dst: id });
  };
  s.onclose = () => { const c = peerjs.get(id); if (c && c.s === s) peerjs.delete(id); };
}

// ---------- /mm : matchmaking + penghubung chat ----------
const online = new Map(), queue = [], used = new Set();
const genCode = () => { let c; do { c = String(10000000 + crypto.randomInt(90000000)); } while (used.has(c)); used.add(c); setTimeout(() => used.delete(c), 600000); return c; };
function pump() {
  while (queue.length >= 2) {
    const a = queue.shift(), b = queue.shift();
    if (!a.alive || !b.alive) { if (a.alive) queue.unshift(a); if (b.alive) queue.unshift(b); continue; }
    const code = genCode(); a.pair = b; b.pair = a; a.host = true; b.host = false;
    a.send({ t: 'match', code, role: 'host' }); b.send({ t: 'match', code, role: 'guest' });
  }
}
function leave(s, notify) {
  const i = queue.indexOf(s); if (i >= 0) queue.splice(i, 1);
  const p = s.pair; if (p) { s.pair = null; p.pair = null; if (notify && p.alive) p.send({ t: 'gone' }); }
}
function onMM(s) {
  s.onmessage = t => {
    let m; try { m = JSON.parse(t); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    if (m.t === 'hello') {
      const i = String(m.id || '').slice(0, 40);
      if (!i || (online.has(i) && online.get(i) !== s)) { s.send({ t: 'err', m: 'id' }); return s.close(); }
      s.id = i; online.set(i, s); return s.send({ t: 'hi', n: online.size });
    }
    if (!s.id) return;
    switch (m.t) {
      case 'ping': s.send('{"t":"pong"}'); break;
      case 'chat': s.chat = !!m.on; break;
      case 'peers': {
        const a = [...online.values()].filter(x => x !== s && x.chat && x.alive);
        for (let i = a.length - 1; i > 0; i--) { const j = crypto.randomInt(i + 1); [a[i], a[j]] = [a[j], a[i]]; }
        s.send({ t: 'peers', list: a.slice(0, 4).map(x => x.id), n: online.size }); break;
      }
      case 'sig': { const d = online.get(String(m.to)); const raw = J(m.d || {}); if (d && d !== s && raw.length < 16000) d.send({ t: 'sig', from: s.id, d: m.d }); break; }
      case 'find': if (!s.pair && !queue.includes(s)) { queue.push(s); pump(); } break;
      case 'ready': if (s.pair && s.host) s.pair.send({ t: 'go' }); break;
      case 'done': if (s.pair) { s.pair.pair = null; s.pair = null; } break;
      case 'cancel': leave(s, true); break;
    }
  };
  s.onclose = () => { if (s.id && online.get(s.id) === s) online.delete(s.id); leave(s, true); };
}

// ---------- HTTP + upgrade ----------
// ---------- /lb : leaderboard (disimpan di lb.json; nilai dilaporkan oleh game) ----------
const LBF = process.env.LB_FILE || path.join(__dirname, 'lb.json'), KINDS = ['smash', 'asc', 'rank', 'score'];
let board = new Map(); try { board = new Map(Object.entries(JSON.parse(fs.readFileSync(LBF, 'utf8')))); } catch (e) {}
let dirty = 0; setInterval(() => { if (!dirty) return; dirty = 0; fs.writeFile(LBF, J(Object.fromEntries(board)), () => {}); }, 5000).unref();
const clean = (v, n) => String(v || '').replace(/[\x00-\x1f]/g, '').trim().slice(0, n);
const int = v => Math.max(0, Math.min(1e7, Math.floor(+v) || 0));
// ---------- database Neon (Postgres). Aktif bila env DATABASE_URL diisi; tanpa itu hanya lb.json ----------
// Skor ditulis beberapa detik setelah berubah; profil akaun ditulis langsung.
const changed = new Set(); let pool = null, dbReady = false, writing = Promise.resolve();
async function dbStart() {
  if (!process.env.DATABASE_URL) return;
  try {
    if (!pool) { const { Pool } = require('pg'); pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 2, connectionTimeoutMillis: 15000 }); pool.on('error', e => console.error('Neon:', e.message)); }
    await pool.query('CREATE TABLE IF NOT EXISTS leaderboard (id text PRIMARY KEY, data jsonb NOT NULL, updated_at timestamptz NOT NULL DEFAULT now())');
    const { rows } = await pool.query('SELECT id, data FROM leaderboard ORDER BY updated_at DESC LIMIT 5000');
    await pool.query("CREATE TABLE IF NOT EXISTS accounts (id text PRIMARY KEY, username text UNIQUE NOT NULL, pass text NOT NULL, token text, profile jsonb NOT NULL, rc int NOT NULL DEFAULT 0, rd int NOT NULL DEFAULT 0, rt int NOT NULL DEFAULT 0, updated_at timestamptz NOT NULL DEFAULT now())");
    await pool.query('CREATE TABLE IF NOT EXISTS bans (id text PRIMARY KEY)');
    for (const x of (await pool.query('SELECT id, token FROM accounts')).rows) auth.set(x.id, x.token);
    await pool.query("ALTER TABLE accounts ADD COLUMN IF NOT EXISTS rk text NOT NULL DEFAULT ''");
    await pool.query("ALTER TABLE bans ADD COLUMN IF NOT EXISTS why text NOT NULL DEFAULT ''");
    await pool.query('CREATE TABLE IF NOT EXISTS settings (k text PRIMARY KEY, v jsonb NOT NULL)');
    for (const x of (await pool.query('SELECT id, why FROM bans')).rows) bans.set(x.id, x.why);
    events = (await pool.query("SELECT v FROM settings WHERE k = 'events'")).rows[0]?.v || [];
    board = new Map(rows.reverse().map(x => [x.id, x.data])); changed.clear(); dbReady = true; console.log('Neon tersambung, ' + rows.length + ' pemain dimuat'); dbSave();
  } catch (e) { console.error('Neon gagal, coba lagi 30 detik:', e.message); setTimeout(dbStart, 30000).unref(); }
}
function dbSave() {
  return writing = writing.then(async () => {
    if (!dbReady || !changed.size) return;
    const ids = [...changed]; changed.clear();
    try {
      await pool.query('INSERT INTO leaderboard (id, data) SELECT id, data FROM jsonb_to_recordset($1::jsonb) AS t(id text, data jsonb) ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data, updated_at = now()', [J(ids.filter(id => board.has(id)).map(id => ({ id, data: board.get(id) })))]);
    } catch (e) { ids.forEach(id => changed.add(id)); console.error('Neon simpan gagal:', e.message); }
  });
}
setInterval(dbSave, 60000).unref();

function lbReply(m) {
  if (!m || !/^[0-9a-f]{24}$/.test(m.id)) return null;
  const ok = !process.env.DATABASE_URL || (dbReady && auth.get(m.id) === m.tok && !bans.has(m.id)); // dengan database: hanya akaun terdaftar masuk leaderboard
  if (ok) { board.delete(m.id); board.set(m.id, { n: clean(m.name, 12) || 'Pemain', s: clean(m.school, 30), smash: int(m.smash), asc: int(m.asc), rank: int(m.rank), score: int(m.score) });
  if (board.size > 5000) board.delete(board.keys().next().value);
  dirty = 1; changed.add(m.id); setTimeout(dbSave, 3000).unref(); }
  const top = {}, pos = {};
  for (const k of KINDS) {
    const l = [...board].filter(([, x]) => k !== 'asc' || x.asc >= 50).sort((a, b) => b[1][k] - a[1][k]);
    top[k] = l.slice(0, 50).map(([id, x]) => ({ n: x.n, s: x.s, v: x[k], r: x.rank, me: id === m.id }));
    pos[k] = l.findIndex(([id]) => id === m.id) + 1;
  }
  return { top, pos };
}

// ---------- akaun + admin ----------
const auth = new Map(), bans = new Map(), hits = new Map(); let events = [];
setInterval(() => hits.clear(), 60000).unref();
const sha = v => crypto.createHash('sha256').update(String(v)).digest();
const hashPw = (p, salt) => salt + ':' + crypto.scryptSync(String(p), salt, 32).toString('hex');
const fail = (code, error) => ({ code, error });
async function api(path_, m, ip) {
  if (!dbReady) throw fail(503, 'Database belum tersambung');
  const q = async (t, v) => (await pool.query(t, v)).rows;
  if (path_ === '/api/register' || path_ === '/api/login') { const n = (hits.get(ip) || 0) + 1; hits.set(ip, n); if (n > 30) throw fail(429, 'Terlalu banyak percubaan, tunggu seminit'); }
  const token = crypto.randomBytes(24).toString('hex');
  if (path_ === '/api/register' || path_ === '/api/login') {
    const user = String(m.user || '').trim().toLowerCase(), pass = String(m.pass || '');
    if (!/^[a-z0-9_]{3,16}$/.test(user) || pass.length < 6) throw fail(400, 'Nama 3-16 huruf/angka, kata laluan minimum 6');
    let [a] = await q('SELECT * FROM accounts WHERE username = $1', [user]);
    if (path_ === '/api/register') {
      if (a) throw fail(409, 'Nama sudah digunakan');
      let id = /^[0-9a-f]{24}$/.test(m.profile && m.profile.pid) ? m.profile.pid : crypto.randomBytes(12).toString('hex');
      if (bans.has(id)) throw fail(403, 'Pemain ini disekat');
      if (auth.has(id)) id = crypto.randomBytes(12).toString('hex');
      const profile = { ...m.profile, pid: id };
      await q('INSERT INTO accounts (id, username, pass, token, profile) VALUES ($1, $2, $3, $4, $5)', [id, user, hashPw(pass, crypto.randomBytes(16).toString('hex')), token, J(profile)]);
      a = { id, profile };
    } else {
      if (!a || hashPw(pass, a.pass.split(':')[0]) !== a.pass) throw fail(401, 'Nama atau kata laluan salah');
      if (bans.has(a.id)) throw fail(403, 'Akaun ini disekat. ' + bans.get(a.id));
      await q('UPDATE accounts SET token = $2 WHERE id = $1', [a.id, token]);
    }
    auth.set(a.id, token);
    return { token, user, profile: a.profile };
  }
  if (path_ === '/api/sync') {
    const id = [...auth].find(([, t]) => t === m.token)?.[0];
    if (!id) throw fail(401, 'Sesi tamat, sila log masuk semula');
    if (bans.has(id)) throw fail(403, 'Akaun ini disekat. ' + bans.get(id));
    await q('UPDATE accounts SET profile = $2, updated_at = now() WHERE id = $1', [id, J(m.profile || {})]);
    if (m.quiet) return { ok: 1 };
    const ev = events.filter(e => e.ends > Date.now());
    const [r] = await q("UPDATE accounts a SET rc = 0, rd = 0, rt = 0, rk = '' FROM (SELECT id, rc, rd, rt, rk FROM accounts WHERE id = $1 FOR UPDATE) o WHERE a.id = o.id RETURNING o.rc, o.rd, o.rt, o.rk", [id]);
    return { ok: 1, reward: { coin: r.rc, dia: r.rd, tok: r.rt, card: r.rk }, ev };
  }
  if (path_ !== '/api/admin') throw fail(404, 'Tiada');
  const KEY = process.env.ADMIN_KEY || '';
  if (KEY.length < 8) throw fail(503, 'Tetapkan ADMIN_KEY (minimum 8 aksara) di Render');
  if (!crypto.timingSafeEqual(sha(m.key), sha(KEY))) { hits.set(ip, (hits.get(ip) || 0) + 1); if (hits.get(ip) > 10) throw fail(429, 'Tunggu seminit'); throw fail(401, 'Kunci admin salah'); }
  const id = String(m.id || ''), n = v => Math.max(-1e6, Math.min(1e6, Math.floor(+v) || 0)), a = m.action;
  const saveEv = () => q("INSERT INTO settings (k, v) VALUES ('events', $1) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v", [J(events)]);
  if (a === 'delete' || a === 'ban') {
    if (a === 'ban') { const why = String(m.why || '').slice(0, 100); bans.set(id, why); await q('INSERT INTO bans (id, why) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET why = EXCLUDED.why', [id, why]); }
    else { auth.delete(id); await q('DELETE FROM accounts WHERE id = $1', [id]); }
    board.delete(id); changed.delete(id); await dbSave(); await q('DELETE FROM leaderboard WHERE id = $1', [id]);
  } else if (a === 'unban') { bans.delete(id); await q('DELETE FROM bans WHERE id = $1', [id]); }
  else if (a === 'unrank') { board.delete(id); changed.delete(id); await dbSave(); await q('DELETE FROM leaderboard WHERE id = $1', [id]); }
  else if (a === 'kick' || a === 'passwd') {
    if (a === 'passwd') { if (String(m.pass || '').length < 6) throw fail(400, 'Kata laluan minimum 6'); if (!(await q('UPDATE accounts SET pass = $2 WHERE id = $1 RETURNING id', [id, hashPw(m.pass, crypto.randomBytes(16).toString('hex'))])).length) throw fail(400, 'Bukan akaun berdaftar'); }
    auth.delete(id); await q('UPDATE accounts SET token = NULL WHERE id = $1', [id]);
  } else if (a === 'reward' || a === 'rewardall') {
    const card = /^\d-\d$/.test(m.card || '') && a === 'reward' ? m.card : '', v = [n(m.coin), n(m.dia), n(m.tok)];
    const r = a === 'rewardall' ? await q('UPDATE accounts SET rc = rc + $1, rd = rd + $2, rt = rt + $3 RETURNING id', v)
      : await q('UPDATE accounts SET rc = rc + $2, rd = rd + $3, rt = rt + $4, rk = $5 WHERE id = $1 RETURNING id', [id, ...v, card]);
    if (!r.length) throw fail(400, 'Tiada akaun berdaftar untuk diberi');
  } else if (a === 'evadd') {
    const title = String(m.title || '').trim().slice(0, 40), hours = Math.max(1, Math.min(720, +m.hours || 24));
    if (!title) throw fail(400, 'Isi tajuk event');
    events = events.filter(e => e.ends > Date.now()).slice(-9);
    events.push({ id: Date.now(), title, msg: String(m.text || '').slice(0, 120), mult: Math.max(1, Math.min(10, +m.mult || 1)), ends: Date.now() + hours * 3600000 });
    await saveEv();
  } else if (a === 'evdel') { events = events.filter(e => String(e.id) !== id); await saveEv(); }
  const players = await q("SELECT id, username, profile->>'name' AS name, profile->>'coin' AS coin, profile->>'dia' AS dia, profile->>'tok' AS tok, updated_at AS seen FROM accounts ORDER BY updated_at DESC LIMIT 500");
  const [{ total }] = await q('SELECT count(*)::int AS total FROM accounts');
  const known = new Set(players.map(x => x.id));
  for (const [i, x] of board) if (!known.has(i)) players.push({ id: i, name: x.n });
  for (const i of bans.keys()) if (!players.some(x => x.id === i)) players.push({ id: i, name: '(disekat)' });
  return { players: players.map(x => ({ ...x, banned: bans.has(x.id), why: bans.get(x.id) })), events: events.filter(e => e.ends > Date.now()),
    stats: { akaun: total, disekat: bans.size, online: online.size, mencari: queue.length, bilik: peerjs.size } };
}

const ADMIN_PAGE = `<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Admin The Smash</title>
<style>:root{color-scheme:light dark}body{font:15px system-ui;max-width:640px;margin:auto;padding:12px}input,button{font:inherit;padding:7px;margin:2px;max-width:100%}section,article{border-top:1px solid #8886;padding:8px 0}h2{font-size:17px;margin:4px 0}.n{width:80px}</style>
<h1>Admin The Smash: Origin</h1><input id="key" type="password" placeholder="Kunci admin"><button id="go">Buka / segar semula</button><p id="msg"></p><p id="stats"></p>
<section><h2>Event & pengumuman</h2><input id="title" placeholder="Tajuk"><input id="text" placeholder="Mesej"><input class="n" id="hours" type="number" placeholder="Jam"><input class="n" id="mult" type="number" placeholder="Coin x"><button id="evadd">Tambah event</button><div id="evs"></div></section>
<section><h2>Reward</h2><input class="n" id="coin" type="number" placeholder="Coin"><input class="n" id="dia" type="number" placeholder="Diamond"><input class="n" id="tok" type="number" placeholder="Token"><input class="n" id="card" placeholder="Card 0-0"><br><button id="all">Hantar kepada SEMUA</button><br><small>Nombor negatif untuk tolak. Card: pasukan-nombor, cth 3-0 Hafiz, 4-0 Zikri.</small></section>
<section><h2>Pemain</h2><input id="find" placeholder="Cari nama"><input id="why" placeholder="Sebab ban"><input id="pass" placeholder="Kata laluan baharu"><div id="list"></div></section>
<script>
const $=i=>document.getElementById(i);let D={players:[],events:[]};
const el=(t,x)=>Object.assign(document.createElement(t),{textContent:x||''});
async function call(action,id){$('msg').textContent='Memuat...';const b={action,id};for(const k of ['key','title','text','hours','mult','coin','dia','tok','card','why','pass'])b[k]=$(k).value;
try{const r=await fetch('/api/admin',{method:'POST',body:JSON.stringify(b)}),j=await r.json();if(!r.ok)throw Error(j.error);D=j;$('msg').textContent=action==='list'?'':'Selesai';draw()}catch(e){$('msg').textContent=e.message}}
function btn(box,label,action,id,sure){const b=el('button',label);b.onclick=()=>{if(sure&&!b.dataset.ok){b.dataset.ok=1;b.textContent='Pasti?';return}call(action,id)};box.append(b)}
function draw(){const s=D.stats;$('stats').textContent=Object.keys(s).map(k=>k+': '+s[k]).join(' · ');$('evs').textContent='';
for(const e of D.events){const a=el('article',e.title+' · coin x'+e.mult+' · tamat '+new Date(e.ends).toLocaleString());btn(a,'Buang','evdel',e.id,1);$('evs').append(a)}
$('list').textContent='';const f=$('find').value.toLowerCase();for(const p of D.players){const t=(p.username||'(tetamu)')+' · '+(p.name||'')+(p.username?' · '+(p.coin||0)+' coin · '+(p.dia||0)+' dia · '+(p.tok||0)+' token':'')+(p.banned?' · DISEKAT '+(p.why||''):'');if(!t.toLowerCase().includes(f))continue;const a=el('article');a.append(el('div',t));
if(p.username){btn(a,'Reward','reward',p.id);btn(a,'Kick','kick',p.id,1);btn(a,'Tukar kata laluan','passwd',p.id,1)}btn(a,p.banned?'Nyahsekat':'Ban',p.banned?'unban':'ban',p.id,1);btn(a,'Buang ranking','unrank',p.id,1);btn(a,'Padam','delete',p.id,1);$('list').append(a)}}
$('go').onclick=()=>call('list');$('evadd').onclick=()=>call('evadd');$('all').onclick=function(){if(this.dataset.ok){delete this.dataset.ok;this.textContent='Hantar kepada SEMUA';call('rewardall')}else{this.dataset.ok=1;this.textContent='Pasti hantar semua?'}};$('find').oninput=()=>D.stats&&draw();
</script>`;

const srv = http.createServer((req, res) => {
  const p = (req.url || '/').split('?')[0];
  if (p === '/admin') { res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' }); return res.end(ADMIN_PAGE); }
  if (p.startsWith('/api/') && req.method === 'POST') {
    let body = ''; req.on('data', d => { body += d; if (body.length > 30000) req.destroy(); });
    req.on('end', async () => {
      let code = 200, out;
      try { out = await api(p, JSON.parse(body) || {}, String(req.headers['x-forwarded-for'] || req.socket.remoteAddress).split(',').pop().trim()); }
      catch (e) { code = e.code > 99 ? e.code : 500; out = { error: e.code > 99 ? e.error : 'Ralat server' }; if (code === 500) console.error(e.message); }
      res.writeHead(code, { 'content-type': 'application/json', 'access-control-allow-origin': '*' }); res.end(J(out));
    });
    return;
  }
  if (p === '/lb' && req.method === 'POST') {
    let body = ''; req.on('data', d => { body += d; if (body.length > 2000) req.destroy(); });
    req.on('end', () => { let r = null; try { r = lbReply(JSON.parse(body)); } catch (e) {} res.writeHead(r ? 200 : 400, { 'content-type': 'application/json', 'access-control-allow-origin': '*' }); res.end(J(r || { ok: 0 })); });
    return;
  }
  if ((p === '/' || p === '/index.html') && fs.existsSync(GAME)) { res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' }); return fs.createReadStream(GAME).pipe(res); }
  if (p === '/sw.js') { const f = path.join(__dirname, 'sw.js'); if (fs.existsSync(f)) { res.writeHead(200, { 'content-type': 'text/javascript; charset=utf-8', 'cache-control': 'no-cache' }); return fs.createReadStream(f).pipe(res); } }
  res.writeHead(200, { 'content-type': 'application/json', 'access-control-allow-origin': '*' });
  res.end(J({ ok: 1, online: online.size, searching: queue.length, rooms: peerjs.size, db: dbReady }));
});
srv.on('upgrade', (req, sock) => {
  const u = new URL(req.url, 'http://x'), key = req.headers['sec-websocket-key'], org = req.headers.origin || '';
  if (!key || (u.pathname !== '/mm' && u.pathname !== '/peerjs') || (ORIGINS.length && org && !ORIGINS.includes(org))) { sock.write('HTTP/1.1 403 Forbidden\r\n\r\n'); return sock.destroy(); }
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' +
    crypto.createHash('sha1').update(key + GUID).digest('base64') + '\r\n\r\n');
  const s = new Sock(sock, u.searchParams); all.add(s);
  (u.pathname === '/mm' ? onMM : onPeerjs)(s);
  const prev = s.onclose; s.onclose = () => { all.delete(s); prev && prev(); };
});
const all = new Set();
setInterval(() => { for (const s of all) { if (!s.alive) s.kill(); else { s.alive = false; s.frame(9, Buffer.alloc(0)); } } }, 30000).unref();
if (require.main === module) { dbStart(); process.once('SIGTERM', () => { setTimeout(() => process.exit(0), 8000).unref(); dbSave().then(() => process.exit(0)); }); }
if (require.main === module) srv.listen(PORT, () => console.log('The Smash: Origin [BETA] server di port ' + PORT));
module.exports = srv;
