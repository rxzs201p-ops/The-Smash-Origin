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
  if (asing(s.q.get('pid') || '')) { s.send({ type: 'ERROR', payload: { msg: 'Akaun diasingkan daripada multiplayer' } }); return s.close(); }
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
  for (let i = 0; i < queue.length; i++) {
    const a = queue[i];
    if (!a.alive) { queue.splice(i--, 1); continue; }
    const j = queue.findIndex((b, n) => n > i && b.alive && b.k === a.k);
    if (j < 0) continue;
    const b = queue.splice(j, 1)[0]; queue.splice(i--, 1);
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
      const sampai = asing(String(m.pid || '')); if (sampai) { s.send({ t: 'err', m: 'pen', until: sampai }); return s.close(); }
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
      case 'find': if (!s.pair && !queue.includes(s)) { s.k = String(m.k || '').slice(0, 32); queue.push(s); pump(); } break;
      case 'ready': if (s.pair && s.host) s.pair.send({ t: 'go' }); break;
      case 'done': if (s.pair) { s.pair.pair = null; s.pair = null; } break;
      case 'cancel': leave(s, true); break;
    }
  };
  s.onclose = () => { if (s.id && online.get(s.id) === s) online.delete(s.id); leave(s, true); };
}

// ---------- HTTP + upgrade ----------
// ---------- /lb : leaderboard (disimpan di lb.json; nilai dilaporkan oleh game) ----------
const LBF = process.env.LB_FILE || path.join(__dirname, 'lb.json'), KINDS = ['smash', 'rank', 'score'];
let board = new Map(); try { board = new Map(Object.entries(JSON.parse(fs.readFileSync(LBF, 'utf8')))); } catch (e) {}
let dirty = 0; setInterval(() => { if (!dirty) return; dirty = 0; fs.writeFile(LBF, J(Object.fromEntries([...board].filter(([, x]) => !x.g))), () => {}); }, 5000).unref();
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
    await pool.query('ALTER TABLE accounts ADD COLUMN IF NOT EXISTS pen jsonb');
    // UID berurutan (000001, 000002, ...). Akaun lama dinomborkan sekali sahaja.
    await pool.query('CREATE SEQUENCE IF NOT EXISTS account_no');
    await pool.query('ALTER TABLE accounts ADD COLUMN IF NOT EXISTS no int');
    await pool.query("UPDATE accounts a SET no = s.n FROM (SELECT id, COALESCE((SELECT max(no) FROM accounts), 0) + row_number() OVER (ORDER BY CASE WHEN profile->>'joined' ~ '^[0-9]{1,15}$' THEN (profile->>'joined')::bigint END NULLS LAST, updated_at, id) AS n FROM accounts WHERE no IS NULL) s WHERE a.id = s.id");
    await pool.query("SELECT setval('account_no', COALESCE(max(no), 1), max(no) IS NOT NULL) FROM accounts");
    await pool.query("ALTER TABLE accounts ALTER COLUMN no SET DEFAULT nextval('account_no')");
    for (const x of (await pool.query('SELECT id, token, pen, profile FROM accounts')).rows) { auth.set(x.id, x.token); if (x.pen) pens.set(x.id, x.pen); stats.set(x.id, STAT(x.profile || {})); }
    await pool.query("ALTER TABLE accounts ADD COLUMN IF NOT EXISTS rk text NOT NULL DEFAULT ''");
    await pool.query("ALTER TABLE bans ADD COLUMN IF NOT EXISTS why text NOT NULL DEFAULT ''");
    await pool.query('CREATE TABLE IF NOT EXISTS settings (k text PRIMARY KEY, v jsonb NOT NULL)');
    await pool.query('CREATE TABLE IF NOT EXISTS friends (a text NOT NULL, b text NOT NULL, ok boolean NOT NULL DEFAULT false, PRIMARY KEY (a, b))');
    for (const x of (await pool.query('SELECT id, why FROM bans')).rows) bans.set(x.id, x.why);
    cfg = { ...cfg, ...(await pool.query("SELECT v FROM settings WHERE k = 'cfg'")).rows[0]?.v };
    game = (await pool.query("SELECT v FROM settings WHERE k = 'game'")).rows[0]?.v || null;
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

// pemain tetamu: hanya dalam memori (tidak masuk database, hilang bila server restart)
const guests = new Map();
function lbReply(m) {
  if (!m || !/^[0-9a-f]{24}$/.test(m.id)) return null;
  const gk = /^[0-9a-f]{32}$/.test(m.gk) ? m.gk : '';
  const tamu = !!process.env.DATABASE_URL && dbReady && !auth.has(m.id) && !!gk && !bans.has(m.id) && (!guests.has(m.id) || guests.get(m.id).gk === gk);
  if (tamu) { // RP dihadkan mengikut jumlah menang, kerana angka tetamu tidak boleh disahkan
    const played = int(m.played), won = Math.min(int(m.won), played);
    const p = { name: clean(m.name, 12) || 'Pemain', school: clean(m.school, 30), cid: /^\d-\d$/.test(m.cid) ? m.cid : '0-0', xp: int(m.xp), papar: clean(m.papar, 24), rp: Math.min(int(m.rank), won * 100), score: Math.min(int(m.score), 100), won, played };
    guests.delete(m.id); guests.set(m.id, { gk, p, t: Date.now() });
    if (guests.size > 2000) { const lama = guests.keys().next().value; guests.delete(lama); board.delete(lama); }
    board.delete(m.id); board.set(m.id, { n: p.name, s: p.school, smp: int(m.smPt), rank: p.rp, score: p.score, g: 1 });
  } else if (gk && auth.get(m.id) === m.tok) for (const [gid, g] of guests) if (g.gk === gk) { guests.delete(gid); board.delete(gid); } // sudah daftar: buang salinan tetamu
  const ok = !tamu && (!process.env.DATABASE_URL || (dbReady && auth.get(m.id) === m.tok && !bans.has(m.id) && !banPen(m.id))); // tetamu diuruskan di atas
  const t = process.env.DATABASE_URL ? stats.get(m.id) : null; // dengan database, angka diambil dari rekod yang disahkan
  if (t) m = { ...m, smPt: t.smPt, rank: t.rp, score: t.score };
  if (ok) { board.delete(m.id); board.set(m.id, { n: clean(m.name, 12) || 'Pemain', s: clean(m.school, 30), smp: int(m.smPt), rank: int(m.rank), score: int(m.score) });
  if (board.size > 5000) board.delete(board.keys().next().value);
  dirty = 1; changed.add(m.id); setTimeout(dbSave, 3000).unref(); }
  const top = {}, pos = {};
  for (const k of KINDS) {
    const f = k === 'smash' ? 'smp' : k; // smp = poin yang diraih melalui smash (bukan jumlah cubaan smash)
    const l = [...board].sort((a, b) => (b[1][f] || 0) - (a[1][f] || 0));
    top[k] = l.slice(0, 50).map(([id, x]) => ({ n: x.n, s: x.s, v: x[f] || 0, r: x.rank, me: id === m.id, uid: process.env.DATABASE_URL ? id : undefined })) /* uid: untuk buka profil dari leaderboard */;
    pos[k] = l.findIndex(([id]) => id === m.id) + 1;
  }
  return { top, pos };
}

// ---------- akaun + admin ----------
const auth = new Map(), bans = new Map(), hits = new Map(); let events = [], cfg = { maint: '', codes: [], log: [] }, game = null;
// penutupan bertarikh: cfg.shut = { from, to (0 = sampai dibuka), msg }
const shutInfo = () => cfg.shut && (!cfg.shut.to || cfg.shut.to > Date.now()) ? cfg.shut : null;
const closed = () => { const s = shutInfo(); return !!s && Date.now() >= s.from; };
const setKV = (k, v) => pool.query('INSERT INTO settings (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v', [k, J(v)]);
const keyOk = k => (process.env.ADMIN_KEY || '').length >= 8 && crypto.timingSafeEqual(sha(k), sha(process.env.ADMIN_KEY));
setInterval(() => hits.clear(), 60000).unref();
const sha = v => crypto.createHash('sha256').update(String(v)).digest();
const hashPw = (p, salt) => salt + ':' + crypto.scryptSync(String(p), salt, 32).toString('hex');
const fail = (code, error) => ({ code, error });

// ---------- KESELAMATAN: had permintaan + kesan penipuan ----------
// Had seminit. Had IP longgar sebab satu sekolah/rumah berkongsi IP yang sama.
const LIMIT = { ip: 3000, version: 1200, sync: 20, lb: 12, redeem: 6 };
const rate = new Map(); setInterval(() => rate.clear(), 60000).unref();
const over = (k, max) => { const n = (rate.get(k) || 0) + 1; rate.set(k, n); return n > max; };
const sibuk = 'Terlalu banyak permintaan, tunggu seminit';
const ipOf = req => String(req.headers['x-forwarded-for'] || req.socket.remoteAddress).split(',').pop().trim();
// Hukuman: -50 RP, -30 score kecemerlangan, ban 12 jam, 3 hari tanpa multiplayer (lawan CPU Nightmare)
const BAN_MS = 12 * 3600000, ASING_MS = 3 * 86400000, pens = new Map(), stats = new Map();
const banPen = id => { const p = pens.get(id); return p && p.banUntil > Date.now() ? p : null; };
const asing = id => { const p = pens.get(id); return p && p.until > Date.now() ? p.until : 0; };
const banText = p => 'Penipuan (cheat) dikesan. Akaun disekat sehingga ' + new Date(p.banUntil).toLocaleString('ms-MY', { timeZone: 'Asia/Kuala_Lumpur', day: 'numeric', month: 'long', hour: 'numeric', minute: '2-digit' });
const STAT = p => ({ rp: int(p.rp), peak: int(p.peak), smPt: int(p.smPt), score: p.score === undefined ? 100 : int(p.score), won: int(p.won), played: int(p.played), quits: int(p.quits) });
// bandingkan profil baharu dengan yang terakhir disimpan; pulangkan sebab jika mustahil
function periksa(old, p, saat) {
  for (const k of ['rp', 'peak', 'smPt', 'score', 'won', 'played']) if (p[k] !== undefined && !(Number.isFinite(+p[k]) && +p[k] >= 0)) return 'nilai ' + k + ' tidak sah';
  if (old && old.won === undefined) return null; // rekod sangat lama: tiada asas perbandingan
  const n = STAT(p), o = STAT(old || {}), dm = n.won - o.won, dp = n.played - o.played, menang = Math.max(0, dm);
  if (n.won > n.played) return 'menang melebihi jumlah match';
  if (old && dp > 2 + Math.floor(saat / 20)) return 'terlalu banyak match dalam masa singkat';
  if (old && dm > Math.max(0, dp)) return 'kemenangan tidak sepadan dengan match';
  if (n.rp - o.rp > 30 * menang) return 'RP naik tidak masuk akal';
  if (n.peak > Math.max(o.peak, o.rp + 30 * menang)) return 'RP tertinggi tidak masuk akal';
  if (n.score - o.score > 2 * menang) return 'score kecemerlangan tidak masuk akal';
  if ((!old || old.smPt !== undefined) && n.smPt - o.smPt > 25 * (Math.max(0, dp) + Math.max(0, n.quits - o.quits) + 1) + Math.floor(saat / 4)) return 'poin smash tidak masuk akal';
  return null;
}
const simpanPen = (id, profile) => pool.query('UPDATE accounts SET pen = $2, profile = $3, updated_at = now() WHERE id = $1', [id, J(pens.get(id) || null), J(profile)]);
function kemasBoard(id) { const x = board.get(id), t = stats.get(id); if (!x || !t) return; board.set(id, { ...x, smp: t.smPt, rank: t.rp, score: t.score }); dirty = 1; changed.add(id); setTimeout(dbSave, 3000).unref(); }
// buang semua nilai yang tidak masuk akal (kembali ke rekod sah terakhir) lalu kenakan penalti
async function hukum(id, asas, profile, why) {
  const o = STAT(asas || {}), rev = Date.now();
  pens.set(id, { rev, banUntil: rev + BAN_MS, until: rev + ASING_MS, why, before: o });
  const fixed = { ...(asas || profile), ...o, rp: Math.max(0, o.rp - 50), score: Math.max(0, o.score - 30), pid: id, penRev: rev };
  stats.set(id, STAT(fixed)); kemasBoard(id); await simpanPen(id, fixed);
  cfg.log = [new Date().toISOString().slice(0, 16).replace('T', ' ') + ' CHEAT ' + id + ' · ' + why, ...cfg.log].slice(0, 20); await setKV('cfg', cfg);
}
// ---------- sosial: cari pemain, rakan, ajakan PvP tanpa RP ----------
const seen = new Map(), invites = new Map();
const kodUid = n => n ? String(n).padStart(6, '0') : '';
async function social(m, q) {
  if (m.a === 'view') { // lihat profil sahaja: tidak perlu akaun
    const to = String(m.id || '').slice(0, 40), g = guests.get(to);
    if (g) return { p: { uid: to, ...g.p, guest: 1, online: Date.now() - g.t < 180000 } };
    const [r] = await q('SELECT id, profile, no FROM accounts WHERE id = $1', [to]);
    if (!r || bans.has(to)) throw fail(404, 'Pemain tidak dijumpai');
    const p = r.profile || {}, t = STAT(p);
    return { p: { uid: r.id, code: kodUid(r.no), name: clean(p.name, 12) || 'Pemain', school: clean(p.school, 30), xp: int(p.xp), cid: clean(p.cid, 8), papar: clean(p.papar, 24), rp: t.rp, score: t.score, won: t.won, played: t.played, online: disambung(r.id) || Date.now() - (seen.get(r.id) || 0) < 100000 } };
  }
  const id = [...auth].find(([, t]) => t === m.token)?.[0];
  if (!id) throw fail(401, 'Sesi tamat, sila log masuk semula');
  if (bans.has(id) || banPen(id)) throw fail(403, 'Akaun ini disekat');
  if (over('so' + id, 60)) throw fail(429, 'Terlalu kerap, tunggu seminit');
  seen.set(id, Date.now());
  if (m.a === 'me') { const [r] = await q('SELECT no FROM accounts WHERE id = $1', [id]); return { code: kodUid(r && r.no) }; }
  const to = String(m.id || '').slice(0, 40), act = String(m.a || '');
  const pub = r => { const p = r.profile || {}, t = STAT(p); return { uid: r.id, code: kodUid(r.no), name: clean(p.name, 12) || 'Pemain', school: clean(p.school, 30), xp: int(p.xp), cid: clean(p.cid, 8), papar: clean(p.papar, 24), rp: t.rp, score: t.score, won: t.won, played: t.played, online: disambung(r.id) || Date.now() - (seen.get(r.id) || 0) < 100000 }; };
  const rel = () => q('SELECT a, b, ok FROM friends WHERE (a = $1 AND b = $2) OR (a = $2 AND b = $1)', [id, to]);
  const isFriend = async () => (await rel()).some(x => x.ok);
  if (act === 'search') {
    const k = clean(m.q, 24).replace(/[\\%_]/g, '');
    if (k.length < 2) return { list: [] };
    const rows = await q("SELECT id, profile, no FROM accounts WHERE id <> $1 AND (profile->>'name' ILIKE $2 OR no = $3) LIMIT 10", [id, '%' + k + '%', /^\d{1,9}$/.test(k) ? Number(k) : 0]);
    return { list: rows.filter(r => !bans.has(r.id)).map(pub) };
  }
  if (act === 'profile') {
    const [r] = await q('SELECT id, profile, no FROM accounts WHERE id = $1', [to]);
    if (!r || bans.has(to)) throw fail(404, 'Pemain tidak dijumpai');
    const x = (await rel())[0];
    return { p: pub(r), rel: !x ? '' : x.ok ? 'friend' : x.a === id ? 'sent' : 'asked' };
  }
  if (act === 'add') {
    if (to === id || !auth.has(to)) throw fail(400, 'Pemain tidak sah');
    const x = (await rel())[0];
    if (!x) {
      const [c] = await q('SELECT count(*)::int AS n FROM friends WHERE a = $1 OR b = $1', [id]);
      if (c.n >= 100) throw fail(400, 'Senarai rakan penuh');
      await q('INSERT INTO friends (a, b) VALUES ($1, $2) ON CONFLICT DO NOTHING', [id, to]);
    } else if (!x.ok && x.a === to) await q('UPDATE friends SET ok = true WHERE a = $1 AND b = $2', [to, id]);
    return { ok: 1 };
  }
  if (act === 'remove') { await q('DELETE FROM friends WHERE (a = $1 AND b = $2) OR (a = $2 AND b = $1)', [id, to]); return { ok: 1 }; }
  if (act === 'list') {
    const rows = await q('SELECT c.id, c.profile, c.no, f.ok, f.a FROM friends f JOIN accounts c ON c.id = CASE WHEN f.a = $1 THEN f.b ELSE f.a END WHERE f.a = $1 OR f.b = $1', [id]);
    return { list: rows.map(r => ({ ...pub(r), rel: r.ok ? 'friend' : r.a === id ? 'sent' : 'asked' })) };
  }
  if (act === 'invite') {
    if (asing(id) || asing(to)) throw fail(403, 'Multiplayer disekat');
    if (!await isFriend()) throw fail(403, 'Hanya rakan boleh diajak');
    if (!disambung(to) && Date.now() - (seen.get(to) || 0) > 100000) throw fail(409, 'Pemain tidak dalam talian');
    const key = crypto.randomBytes(8).toString('hex');
    invites.set(to, { from: id, key, t: Date.now() }); rtTolak(to, { ev: 'inv' });
    return { key };
  }
  if (act === 'inbox') {
    const v = invites.get(id);
    if (!v || Date.now() - v.t > 60000) { invites.delete(id); return { inv: null }; }
    const [r] = await q('SELECT id, profile, no FROM accounts WHERE id = $1', [v.from]);
    return { inv: r ? { key: v.key, from: pub(r) } : null };
  }
  if (act === 'done') { invites.delete(id); return { ok: 1 }; }
  throw fail(400, 'Tindakan tidak sah');
}

async function api(path_, m, ip) {
  if (!dbReady) throw fail(503, 'Database belum tersambung');
  const q = async (t, v) => (await pool.query(t, v)).rows;
  if (path_ === '/api/register' || path_ === '/api/login') { const n = (hits.get(ip) || 0) + 1; hits.set(ip, n); if (n > 30) throw fail(429, 'Terlalu banyak percubaan, tunggu seminit'); }
  if (closed() && ['/api/register', '/api/login', '/api/redeem'].includes(path_)) throw fail(503, 'Game ditutup untuk penyelenggaraan');
  const token = crypto.randomBytes(24).toString('hex');
  if (path_ === '/api/register' || path_ === '/api/login') {
    const user = String(m.user || '').trim().toLowerCase(), pass = String(m.pass || '');
    if (!/^[a-z0-9_]{3,16}$/.test(user) || pass.length < 6) throw fail(400, 'Nama 3-16 huruf/angka, kata laluan minimum 6');
    let [a] = await q('SELECT * FROM accounts WHERE username = $1', [user]);
    if (path_ === '/api/register') {
      if (a) throw fail(409, 'Nama sudah digunakan');
      let id = /^[0-9a-f]{24}$/.test(m.profile && m.profile.pid) ? m.profile.pid : crypto.randomBytes(12).toString('hex');
      if (bans.has(id)) throw fail(403, 'Pemain ini disekat');
      if (banPen(id)) throw fail(403, banText(pens.get(id)));
      const warisan = asing(id) ? pens.get(id) : null; // akaun baharu pada peranti yang masih diasingkan
      if (auth.has(id)) id = crypto.randomBytes(12).toString('hex');
      const profile = { ...m.profile, pid: id };
      await q('INSERT INTO accounts (id, username, pass, token, profile) VALUES ($1, $2, $3, $4, $5)', [id, user, hashPw(pass, crypto.randomBytes(16).toString('hex')), token, J(profile)]);
      a = { id, profile }; auth.set(id, token); stats.set(id, STAT(profile));
      const why = periksa(null, profile, 0);
      if (why) { await hukum(id, null, profile, why); throw fail(403, banText(pens.get(id))); }
      if (warisan) { pens.set(id, warisan); a.profile = { ...profile, penRev: warisan.rev }; await simpanPen(id, a.profile); }
    } else {
      if (!a || hashPw(pass, a.pass.split(':')[0]) !== a.pass) throw fail(401, 'Nama atau kata laluan salah');
      if (bans.has(a.id)) throw fail(403, 'Akaun ini disekat. ' + bans.get(a.id));
      if (banPen(a.id)) throw fail(403, banText(pens.get(a.id)));
      await q('UPDATE accounts SET token = $2 WHERE id = $1', [a.id, token]);
    }
    auth.set(a.id, token);
    stats.set(a.id, STAT(a.profile));
    return { token, user, profile: { ...a.profile, ...STAT(a.profile), penRev: pens.get(a.id)?.rev || 0 }, pen: asing(a.id) };
  }
  if (path_ === '/api/sync') {
    const id = [...auth].find(([, t]) => t === m.token)?.[0];
    if (!id) throw fail(401, 'Sesi tamat, sila log masuk semula');
    if (bans.has(id)) throw fail(403, 'Akaun ini disekat. ' + bans.get(id));
    if (banPen(id)) throw fail(403, banText(pens.get(id)));
    if (over('s' + id, LIMIT.sync)) throw fail(429, sibuk);
    if (!m.profile || typeof m.profile !== 'object') throw fail(400, 'Profil tiada');
    const [row] = await q('SELECT profile, updated_at FROM accounts WHERE id = $1', [id]);
    if (!row) throw fail(401, 'Akaun tiada');
    const pen = pens.get(id);
    // peranti belum menerima pembetulan: jangan terima datanya, hantar rekod server
    if (pen && m.profile.penRev !== pen.rev) return m.quiet ? { ok: 1 } : { ok: 1, fix: { ...row.profile, penRev: pen.rev }, pen: asing(id), reward: { coin: 0, dia: 0, tok: 0, card: '' }, ev: [] };
    const why = periksa(row.profile, m.profile, (Date.now() - new Date(row.updated_at || Date.now())) / 1000);
    if (why) { await hukum(id, row.profile, m.profile, why); throw fail(403, banText(pens.get(id))); }
    const profile = { ...m.profile, pid: id, penRev: pen ? pen.rev : 0 };
    stats.set(id, STAT(profile));
    await q('UPDATE accounts SET profile = $2, updated_at = now() WHERE id = $1', [id, J(profile)]);
    if (m.quiet) return { ok: 1 };
    const ev = events.filter(e => e.ends > Date.now());
    const [r] = await q("UPDATE accounts a SET rc = 0, rd = 0, rt = 0, rk = '' FROM (SELECT id, rc, rd, rt, rk FROM accounts WHERE id = $1 FOR UPDATE) o WHERE a.id = o.id RETURNING o.rc, o.rd, o.rt, o.rk", [id]);
    return { ok: 1, reward: { coin: r.rc, dia: r.rd, tok: r.rt, card: r.rk }, ev, pen: asing(id) };
  }
  if (path_ === '/api/social') return social(m, q);
  if (path_ === '/api/redeem') {
    const id = [...auth].find(([, t]) => t === m.token)?.[0], c = cfg.codes.find(x => x.code === String(m.code || '').trim().toUpperCase());
    const n = (hits.get(ip) || 0) + 1; hits.set(ip, n); if (n > 30) throw fail(429, 'Tunggu seminit');
    if (!id || bans.has(id)) throw fail(401, 'Sila log masuk');
    if (banPen(id)) throw fail(403, banText(pens.get(id)));
    if (over('r' + id, LIMIT.redeem)) throw fail(429, sibuk);
    if (!c || c.ids.includes(id) || c.ids.length >= c.max) throw fail(400, 'Kod tidak sah atau sudah digunakan');
    c.ids.push(id); await q('UPDATE accounts SET rc = rc + $2, rd = rd + $3, rt = rt + $4 WHERE id = $1', [id, c.coin, c.dia, c.tok]); await setKV('cfg', cfg);
    return { ok: 1 };
  }
  if (path_ !== '/api/admin') throw fail(404, 'Tiada');
  const KEY = process.env.ADMIN_KEY || '';
  if (KEY.length < 8) throw fail(503, 'Tetapkan ADMIN_KEY (minimum 8 aksara) di Render');
  if (!crypto.timingSafeEqual(sha(m.key), sha(KEY))) { hits.set(ip, (hits.get(ip) || 0) + 1); if (hits.get(ip) > 10) throw fail(429, 'Tunggu seminit'); throw fail(401, 'Kunci admin salah'); }
  let id = String(m.id || '');
  if (!id && (m.action === 'ban' || m.action === 'unban')) { id = (await q('SELECT * FROM accounts WHERE username = $1', [String(m.user || '').trim().toLowerCase()]))[0]?.id; if (!id) throw fail(400, 'Username tidak dijumpai'); }
  const n = v => Math.max(-1e6, Math.min(1e6, Math.floor(+v) || 0)), a = m.action;
  const saveEv = () => q("INSERT INTO settings (k, v) VALUES ('events', $1) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v", [J(events)]);
  if (a === 'delete' || a === 'ban') {
    if (a === 'ban') { const why = String(m.why || '').slice(0, 100); bans.set(id, why); await q('INSERT INTO bans (id, why) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET why = EXCLUDED.why', [id, why]); }
    else { auth.delete(id); pens.delete(id); stats.delete(id); await q('DELETE FROM accounts WHERE id = $1', [id]); }
    board.delete(id); changed.delete(id); await dbSave(); await q('DELETE FROM leaderboard WHERE id = $1', [id]);
  } else if (a === 'pardon') { // batalkan hukuman cheat dan pulangkan nilai sebelum penalti
    const pen = pens.get(id); if (!pen) throw fail(400, 'Tiada hukuman');
    const [row] = await q('SELECT profile FROM accounts WHERE id = $1', [id]);
    const rev = Date.now(), profile = { ...row.profile, ...pen.before, penRev: rev };
    pens.set(id, { ...pen, rev, banUntil: 0, until: 0 }); stats.set(id, STAT(profile)); kemasBoard(id); await simpanPen(id, profile);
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
  else if (a === 'shut') {
    const from = Math.floor(+m.shutFrom) || Date.now(), to = Math.floor(+m.shutTo) || 0;
    if (to && (to <= from || to <= Date.now())) throw fail(400, 'Tarikh buka mesti selepas tarikh tutup dan belum berlalu');
    cfg.shut = { from, to, msg: String(m.shutMsg || '').trim().slice(0, 200) };
  } else if (a === 'open') { cfg.shut = null; }
  else if (a === 'maint') { cfg.maint = String(m.maint || '').slice(0, 120); }
  else if (a === 'codeadd') { const code = String(m.code || '').trim().toUpperCase(); if (!/^[A-Z0-9]{4,20}$/.test(code) || cfg.codes.some(x => x.code === code)) throw fail(400, 'Kod 4-20 huruf/angka dan belum wujud');
    cfg.codes.push({ code, coin: Math.max(0, n(m.gc)), dia: Math.max(0, n(m.gd)), tok: Math.max(0, n(m.gt)), max: Math.max(1, n(m.max) || 100), ids: [] }); }
  else if (a === 'codedel') { cfg.codes = cfg.codes.filter(x => x.code !== id); }
  else if (a === 'rollback') { game = null; await q('DELETE FROM settings WHERE k = $1', ['game']); }
  if (a !== 'list') { cfg.log = [new Date().toISOString().slice(0, 16).replace('T', ' ') + ' ' + a + ' ' + id, ...cfg.log].slice(0, 20); await setKV('cfg', cfg); }
  const players = await q("SELECT id, username, profile->>'name' AS name, profile->>'coin' AS coin, profile->>'dia' AS dia, profile->>'tok' AS tok, updated_at AS seen FROM accounts ORDER BY updated_at DESC LIMIT 2000");
  const [{ total }] = await q('SELECT count(*)::int AS total FROM accounts');
  const known = new Set(players.map(x => x.id));
  for (const [i, x] of board) if (!known.has(i)) players.push({ id: i, name: x.n });
  for (const i of bans.keys()) if (!players.some(x => x.id === i)) players.push({ id: i, name: '(disekat)' });
  return { shut: shutInfo(), top: [...board.values()].sort((x, y) => y.score - x.score).slice(0, 10), log: cfg.log, codes: cfg.codes.map(({ ids, ...c }) => ({ ...c, used: ids.length })), ver: game?.ver || 0, players: players.map(x => ({ ...x, banned: bans.has(x.id), why: bans.get(x.id), cheat: asing(x.id) ? pens.get(x.id).why : '' })), events: events.filter(e => e.ends > Date.now()),
    stats: { akaun: total, disekat: bans.size, online: online.size, mencari: queue.length, bilik: peerjs.size } };
}

const ADMIN_PAGE = `<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Admin The Smash</title>
<style>*{box-sizing:border-box}body{margin:0;font:15px system-ui;background:#0b1230;color:#e8ecff}header{padding:16px;background:linear-gradient(120deg,#4c1d95,#1d4ed8 60%,#ea580c)}h1{margin:0 0 8px;font-size:22px;font-style:italic}main,nav{max-width:760px;margin:auto;padding:8px 12px}nav{display:flex;gap:6px;overflow-x:auto}input,select,button{font:inherit;padding:9px 12px;margin:3px;border-radius:8px;border:1px solid #334479;background:#131d45;color:inherit;max-width:100%}button{background:#2563eb;border:0;font-weight:700}.red{background:#dc2626}.on{background:#f59e0b;color:#111}section{display:none}section.on{display:block;background:none;color:inherit}.card{background:#121a3d;border:1px solid #26336b;border-radius:12px;padding:12px;margin:8px 0;overflow-wrap:anywhere}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(110px,1fr));gap:8px}.grid b{display:block;font-size:26px;color:#fbbf24}.n{width:90px}small{color:#9fb0e8}</style>
<header><h1>🏸 The Smash: Origin · Admin</h1><input id="key" type="password" placeholder="Kunci admin"><button id="go">Masuk / segar semula</button> <span id="msg"></span></header><nav id="nav"></nav><main>
<section id="Ringkasan"><div class="grid" id="stats"></div><div class="card"><b>Penutupan penuh bertarikh</b><p id="shutNow"></p><label>Tutup mulai <input id="shutFrom" type="datetime-local"></label> <label>Buka semula <input id="shutTo" type="datetime-local"></label><br><input id="shutMsg" maxlength="200" placeholder="Sebab / mesej kepada pemain" style="width:100%"><br><button class="red" data-a="shut" data-sure="1">Jadualkan penutupan</button><button data-a="open">Batal / buka sekarang</button><p><small>Kosongkan "Tutup mulai" untuk tutup sekarang. Kosongkan "Buka semula" untuk tutup sehingga anda buka sendiri.</small></p></div><div class="card"><b>Notis penyelenggaraan (game kekal dibuka)</b><br><input id="maint" placeholder="Mesej (kosong = tiada notis)"><button data-a="maint">Simpan</button></div><div class="card"><b>Top 10 skor</b><div id="top"></div></div><div class="card"><b>Log admin</b><div id="log"></div></div></section>
<section id="Pemain"><input id="find" placeholder="Cari username"><select id="filter"><option>Semua</option><option>Online</option><option>Disekat</option></select><div class="card"><input id="user" placeholder="Username"><input id="why" placeholder="Sebab ban"><button class="red" data-a="ban">Ban</button><button data-a="unban">Unban</button></div><div class="card"><small>Untuk butang Reward / Kata laluan:</small><br><input class="n" id="coin" type="number" placeholder="Coin"><input class="n" id="dia" type="number" placeholder="Diamond"><input class="n" id="tok" type="number" placeholder="Token"><input class="n" id="card" placeholder="Card 3-0"><input id="pass" placeholder="Kata laluan baharu"><br><button data-a="rewardall" data-sure="1">Reward SEMUA pemain</button></div><div id="list"></div></section>
<section id="Event"><div class="card"><input id="title" placeholder="Tajuk"><input id="text" placeholder="Mesej"><input class="n" id="hours" type="number" placeholder="Jam"><input class="n" id="mult" type="number" placeholder="Coin x"><button data-a="evadd">Tambah event</button></div><div id="evs"></div></section>
<section id="Kod"><div class="card"><input id="code" placeholder="KOD (cth RAYA2027)"><input class="n" id="gc" type="number" placeholder="Coin"><input class="n" id="gd" type="number" placeholder="Diamond"><input class="n" id="gt" type="number" placeholder="Token"><input class="n" id="max" type="number" placeholder="Had guna"><button data-a="codeadd">Cipta kod</button></div><div id="codes"></div></section>
<section id="Update"><div class="card"><b>Update game</b><p id="ver"></p><input id="file" type="file" accept=".html"><button id="up">Muat naik & terbitkan</button><button class="red" data-a="rollback" data-sure="1">Kembali ke fail asal</button><p><small>Pemain akan nampak butang Update dalam masa seminit. Uji fail dahulu sebelum muat naik.</small></p></div></section>
</main>
<script>
const $=i=>document.getElementById(i),tabs=['Ringkasan','Pemain','Event','Kod','Update'];let D;
const el=(t,x,c)=>Object.assign(document.createElement(t),{textContent:x??'',className:c||''});
function tab(n){for(const t of tabs){$(t).className=t===n?'on':'';$('t'+t).className=t===n?'on':''}}
for(const t of tabs){const b=el('button',t);b.id='t'+t;b.onclick=()=>tab(t);$('nav').append(b)}tab(tabs[0]);
async function call(action,id){$('msg').textContent='Memuat...';const b={action,id};for(const i of document.querySelectorAll('main input:not([type=file]),#key'))b[i.id]=i.type==='datetime-local'&&i.value?new Date(i.value).getTime():i.value;
try{const r=await fetch('/api/admin',{method:'POST',body:JSON.stringify(b)}),j=await r.json();if(!r.ok)throw Error(j.error);D=j;$('msg').textContent='✓';draw()}catch(e){$('msg').textContent=e.message}}
function btn(box,label,a,id,sure,c){const b=el('button',label,c);b.onclick=()=>{if(sure&&!b.dataset.ok){b.dataset.ok=1;b.textContent='Pasti?';return}call(a,id)};box.append(b);return b}
for(const b of document.querySelectorAll('[data-a]')){const t=b.textContent;b.onclick=()=>{if(b.dataset.sure&&!b.dataset.ok){b.dataset.ok=1;b.textContent='Pasti?';return}delete b.dataset.ok;b.textContent=t;call(b.dataset.a)}}
function card(box,text,small){const a=el('div','','card');a.append(el('b',text),el('br'),el('small',small));box.append(a);return a}
function draw(){for(const i of ['stats','top','log','evs','codes'])$(i).textContent='';
for(const [k,v] of Object.entries(D.stats)){const c=el('div','','card');c.append(el('b',v),el('small',k));$('stats').append(c)}
D.top.forEach((x,i)=>$('top').append(el('div',(i+1)+'. '+x.n+' · '+x.score)));for(const l of D.log)$('log').append(el('div',l));
for(const e of D.events)btn(card($('evs'),e.title,'coin x'+e.mult+' · tamat '+new Date(e.ends).toLocaleString()),'Buang','evdel',e.id,1,'red');
for(const c of D.codes)btn(card($('codes'),c.code,c.coin+' coin · '+c.dia+' dia · '+c.tok+' token · diguna '+c.used+'/'+c.max),'Buang','codedel',c.code,1,'red');
const S=D.shut,t=v=>new Date(v).toLocaleString('ms-MY');$('shutNow').textContent=S?(Date.now()>=S.from?'SEDANG DITUTUP':'Dijadualkan tutup '+t(S.from))+(S.to?' · buka semula '+t(S.to):' · sehingga dibuka'):'Game dibuka';
$('ver').textContent=D.ver?'Versi dimuat naik: '+new Date(D.ver).toLocaleString():'Menggunakan index.html asal';list()}
function list(){if(!D)return;$('list').textContent='';const f=$('find').value.toLowerCase(),m=$('filter').value;
for(const p of D.players){const on=p.seen&&Date.now()-Date.parse(p.seen)<60000,u=p.username||'(tetamu) '+(p.name||'');if(!u.toLowerCase().includes(f)||m==='Online'&&!on||m==='Disekat'&&!p.banned)continue;
const a=card($('list'),(on?'🟢 ':'⚪ ')+u+(p.banned?' ⛔':''),p.username?(p.name||'')+' · '+(p.coin||0)+' coin · '+(p.dia||0)+' dia · '+(p.tok||0)+' token · dilihat '+new Date(p.seen).toLocaleString()+(p.why?' · sebab: '+p.why:'')+(p.cheat?' · ⚠ CHEAT: '+p.cheat:''):'Belum daftar');
if(p.cheat)btn(a,'Batal hukuman cheat','pardon',p.id,1);if(p.username){btn(a,'Reward','reward',p.id);btn(a,'Kick','kick',p.id,1);btn(a,'Kata laluan','passwd',p.id,1)}btn(a,p.banned?'Unban':'Ban',p.banned?'unban':'ban',p.id,1,p.banned?'':'red');btn(a,'Buang ranking','unrank',p.id,1);btn(a,'Padam','delete',p.id,1,'red')}}
$('go').onclick=()=>call('list');$('find').oninput=$('filter').onchange=list;
$('up').onclick=async()=>{const f=$('file').files[0];if(!f)return $('msg').textContent='Pilih fail index.html';$('msg').textContent='Memuat naik...';
try{const r=await fetch('/api/upload',{method:'POST',headers:{'x-admin-key':encodeURIComponent($('key').value)},body:f}),j=await r.json();if(!r.ok)throw Error(j.error);await call('list');$('msg').textContent='Diterbitkan ✓'}catch(e){$('msg').textContent=e.message}};
</script>`;

const zlib = require('zlib');
function hantarJson(req, res, code, o) { let b = Buffer.from(J(o)); const h = { 'content-type': 'application/json', 'access-control-allow-origin': '*' };
  if (b.length > 800 && /gzip/.test(req.headers['accept-encoding'] || '')) { b = zlib.gzipSync(b); h['content-encoding'] = 'gzip'; }
  h['content-length'] = b.length; res.writeHead(code, h); res.end(b); }

// ---------- /rt : semua fitur online lewat satu WebSocket (match tetap WebRTC) ----------
const rtSemua = new Set(), rtPemain = new Map(); // id akaun -> sambungan
const disambung = id => [...(rtPemain.get(id) || [])].some(s => s.open && auth.get(id) === s.tok);
function rtTolak(id, o) { for (const s of rtPemain.get(id) || []) if (auth.get(id) === s.tok) s.send(o); }
const rtSiar = o => { for (const s of rtSemua) s.send(o); };
function rtBuang(s) { const set = rtPemain.get(s.uid); if (set) { set.delete(s); if (!set.size) rtPemain.delete(s.uid); } s.uid = null; }
function rtKenal(s, token) { rtBuang(s); if (!token) return;
  const id = [...auth].find(([, t]) => t === token)?.[0]; if (!id) return;
  s.uid = id; s.tok = token; if (!rtPemain.has(id)) rtPemain.set(id, new Set()); rtPemain.get(id).add(s);
  if (invites.has(id)) s.send({ ev: 'inv' }); }
function versi(id) { const ready = !process.env.DATABASE_URL || dbReady; return { now: Date.now(), ...(ready ? { shut: shutInfo() } : {}), ver: game?.ver || 0, maint: cfg.maint, ban: bans.has(id) ? bans.get(id) || 'Melanggar peraturan' : banPen(id) ? banText(pens.get(id)) : null, ...(ready ? { pen: asing(id) } : {}) }; }
function onRt(s, ip) {
  rtSemua.add(s); s.onclose = () => { rtSemua.delete(s); rtBuang(s); };
  s.onmessage = async t => {
    let m; try { m = JSON.parse(t); } catch (e) { return; }
    if (!m || typeof m.p !== 'string') return;
    const b = m.b && typeof m.b === 'object' ? m.b : {}, balas = (c, o) => s.send({ i: m.i, c, o });
    try {
      if (m.p === '/hello') { rtKenal(s, String(b.token || '')); return balas(200, { ok: 1 }); }
      if (m.p === '/version') return balas(200, versi(String(b.id || '')));
      if (over('ip' + ip, LIMIT.ip)) return balas(429, { error: sibuk });
      if (m.p === '/lb') { if (over('lb' + b.id, LIMIT.lb)) return balas(429, { error: sibuk }); const r = closed() ? null : lbReply(b); return balas(r ? 200 : 400, r || { ok: 0 }); }
      if (!['/api/register', '/api/login', '/api/sync', '/api/redeem', '/api/social'].includes(m.p)) return balas(404, { error: 'Tiada' });
      const o = await api(m.p, b, ip);
      if (o && o.token) rtKenal(s, o.token);
      balas(200, o);
    } catch (e) { const c = e.code > 99 ? e.code : 500; if (c === 500) console.error(e.message); balas(c, { error: e.code > 99 ? e.error : 'Ralat server' }); }
  };
}

const srv = http.createServer((req, res) => {
  const p = (req.url || '/').split('?')[0];
  const tolak = () => { req.resume(); res.writeHead(429, { 'content-type': 'application/json', 'access-control-allow-origin': '*', 'retry-after': '60' }); res.end(J({ error: sibuk })); };
  if (p === '/version' && over('v' + ipOf(req), LIMIT.version)) return tolak();
  if (((p.startsWith('/api/') && p !== '/api/admin' && p !== '/api/upload') || p === '/lb') && over('ip' + ipOf(req), LIMIT.ip)) return tolak();
  if (p === '/version') { res.writeHead(200, { 'content-type': 'application/json', 'access-control-allow-origin': '*', 'cache-control': 'no-store' }); return res.end(J(versi(new URL(req.url, 'http://x').searchParams.get('id')))); }
  if (p === '/game' && game) { res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8', 'access-control-allow-origin': '*', 'cache-control': 'no-store', 'content-length': Buffer.byteLength(game.html) }); return res.end(game.html); }
  if ((p === '/' || p === '/index.html') && game) { res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' }); const h = game.html.replace(/<head[^>]*>|<!doctype[^>]*>/i, t => t + '<script>window.GAME_VER=' + game.ver + '</script>'); res.setHeader('content-length', Buffer.byteLength(h)); return res.end(h); }
  if (p === '/api/upload' && req.method === 'POST') {
    const send = (code, o) => { res.writeHead(code, { 'content-type': 'application/json' }); res.end(J(o)); };
    let ok = false; try { ok = keyOk(decodeURIComponent(req.headers['x-admin-key'] || '')); } catch (e) {}
    if (!ok || !dbReady) { req.resume(); return send(ok ? 503 : 401, { error: ok ? 'Database belum tersambung' : 'Kunci admin salah' }); }
    const parts = []; let size = 0; req.on('data', d => { size += d.length; if (size > 5e6) req.destroy(); else parts.push(d); });
    req.on('end', async () => {
      const html = Buffer.concat(parts).toString('utf8');
      if (!/<!doctype html/i.test(html) || !html.includes('sc_akaun') || !html.includes('</html>')) return send(400, { error: 'Ini bukan fail game yang lengkap' });
      try { const g = { ver: Date.now(), html }; await setKV('game', g); game = g; send(200, { ok: 1 }); rtSiar({ ev: 'ver' }); } catch (e) { send(500, { error: 'Gagal disimpan' }); }
    });
    return;
  }
  if (p === '/admin') { res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' }); return res.end(ADMIN_PAGE); }
  if (p.startsWith('/api/') && req.method === 'POST') {
    let body = ''; req.on('data', d => { body += d; if (body.length > 30000) req.destroy(); });
    req.on('end', async () => {
      let code = 200, out;
      try { out = await api(p, JSON.parse(body) || {}, String(req.headers['x-forwarded-for'] || req.socket.remoteAddress).split(',').pop().trim()); }
      catch (e) { code = e.code > 99 ? e.code : 500; out = { error: e.code > 99 ? e.error : 'Ralat server' }; if (code === 500) console.error(e.message); }
      hantarJson(req, res, code, out);
      if (p === '/api/admin' && code === 200 && !/"action":"list"/.test(body)) rtSiar({ ev: 'ver' });
    });
    return;
  }
  if (p === '/lb' && req.method === 'POST') {
    let body = ''; req.on('data', d => { body += d; if (body.length > 2000) req.destroy(); });
    req.on('end', () => { let r = null; let m; try { m = JSON.parse(body); if (m && over('lb' + m.id, LIMIT.lb)) return tolak(); if (!closed()) r = lbReply(m); } catch (e) {} hantarJson(req, res, r ? 200 : 400, r || { ok: 0 }); });
    return;
  }
  if ((p === '/' || p === '/index.html') && fs.existsSync(GAME)) { res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache', 'content-length': fs.statSync(GAME).size }); return fs.createReadStream(GAME).pipe(res); }
  if (p === '/sw.js') { const f = path.join(__dirname, 'sw.js'); if (fs.existsSync(f)) { res.writeHead(200, { 'content-type': 'text/javascript; charset=utf-8', 'cache-control': 'no-cache' }); return fs.createReadStream(f).pipe(res); } }
  res.writeHead(200, { 'content-type': 'application/json', 'access-control-allow-origin': '*' });
  res.end(J({ ok: 1, online: online.size, searching: queue.length, rooms: peerjs.size, db: dbReady }));
});
srv.on('upgrade', (req, sock) => {
  const u = new URL(req.url, 'http://x'), key = req.headers['sec-websocket-key'], org = req.headers.origin || '';
  if (!key || (u.pathname !== '/mm' && u.pathname !== '/peerjs' && u.pathname !== '/rt') || (ORIGINS.length && org && !ORIGINS.includes(org)) || closed()) { sock.write('HTTP/1.1 403 Forbidden\r\n\r\n'); return sock.destroy(); }
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' +
    crypto.createHash('sha1').update(key + GUID).digest('base64') + '\r\n\r\n');
  const s = new Sock(sock, u.searchParams); all.add(s);
  if (u.pathname === '/rt') onRt(s, String(req.headers['x-forwarded-for'] || sock.remoteAddress).split(',').pop().trim()); else (u.pathname === '/mm' ? onMM : onPeerjs)(s);
  const prev = s.onclose; s.onclose = () => { all.delete(s); prev && prev(); };
});
const all = new Set();
setInterval(() => { if (closed()) for (const s of all) s.kill(); }, 5000).unref(); // putuskan yang sedang tersambung
setInterval(() => { for (const s of all) { if (!s.alive) s.kill(); else { s.alive = false; s.frame(9, Buffer.alloc(0)); } } }, 30000).unref();
if (require.main === module) { dbStart(); process.once('SIGTERM', () => { setTimeout(() => process.exit(0), 8000).unref(); dbSave().then(() => process.exit(0)); }); }
if (require.main === module) srv.listen(PORT, () => console.log('The Smash: Origin [BETA] server di port ' + PORT));
module.exports = srv;
