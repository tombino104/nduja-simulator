// 'Nduja Simulator: static file server + WebSocket relay for the PvP arena + Elo leaderboard.
//
// The game is peer-authoritative: every client broadcasts its own state ("presence") and decides
// for itself when it was hit. The server therefore does not simulate anything. It only
//   * keeps rooms (the arena code typed in the lobby),
//   * collects the latest presence of every player and fans it out ~15 times a second,
//   * stores the Elo ratings in SQLite.
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import { WebSocketServer } from 'ws';

const here = path.dirname(fileURLToPath(import.meta.url));
const env = process.env;
export const CONFIG = {
  port: +env.PORT || 3000,
  host: env.HOST || '0.0.0.0',
  publicDir: path.resolve(env.PUBLIC_DIR || path.join(here, '..', 'public')),
  dataDir: path.resolve(env.DATA_DIR || path.join(here, '..', 'data')),
  maxPlayers: +env.MAX_PLAYERS || 12,        // per room
  maxRooms: +env.MAX_ROOMS || 200,
  maxConnections: +env.MAX_CONNECTIONS || 300,
  tickMs: +env.TICK_MS || 66,                // snapshot rate (~15/s, same as the client send rate)
  maxMsgBytes: 6 * 1024,                     // a presence is ~0.5 KB; chat + hit lists stay far below this
  msgPerSec: 40,                             // per socket, sustained (the game sends ~15)
  allowedOrigins: (env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean),
};

/* ---------------------------------------------------------------- database */
export function openDb(dir) {
  fs.mkdirSync(dir, { recursive: true });
  const db = new DatabaseSync(path.join(dir, 'nduja.sqlite'));
  db.exec(`PRAGMA journal_mode = WAL;
    CREATE TABLE IF NOT EXISTS ratings (
      uid   TEXT PRIMARY KEY,
      name  TEXT NOT NULL,
      elo   REAL NOT NULL,
      games INTEGER NOT NULL,
      wins  INTEGER NOT NULL,
      at    INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS ratings_elo ON ratings (elo DESC);`);
  return db;
}

const UID_RE = /^[A-Za-z0-9_-]{16,64}$/;
const ROOM_RE = /^[a-z0-9_.-]{1,20}$/;
const cleanName = s => String(s ?? '').replace(/[\u0000-\u001f\u007f<>]/g, '').trim().slice(0, 16) || '?';

/* ----------------------------------------------------------------- helpers */
const MIME = {
  '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8', '.svg': 'image/svg+xml', '.png': 'image/png', '.jpg': 'image/jpeg',
  '.ico': 'image/x-icon', '.woff2': 'font/woff2', '.webmanifest': 'application/manifest+json', '.txt': 'text/plain; charset=utf-8',
};
const SEC_HEADERS = {
  'X-Content-Type-Options': 'nosniff',
  'Referrer-Policy': 'no-referrer',
  'X-Frame-Options': 'SAMEORIGIN',
};

function clientIp(req) {
  const h = req.headers;
  return String(h['cf-connecting-ip'] || (h['x-forwarded-for'] || '').split(',')[0] || req.socket.remoteAddress || '').trim();
}

/** Tiny token bucket per key. */
function makeLimiter(perMin, burst) {
  const buckets = new Map();
  setInterval(() => { const now = Date.now(); for (const [k, b] of buckets) if (now - b.t > 120000) buckets.delete(k); }, 60000).unref();
  return key => {
    const now = Date.now();
    let b = buckets.get(key);
    if (!b) b = { n: burst, t: now };
    b.n = Math.min(burst, b.n + (now - b.t) * perMin / 60000); b.t = now;
    buckets.set(key, b);
    if (b.n < 1) return false;
    b.n -= 1; return true;
  };
}

function send(res, code, body, headers = {}) {
  const isObj = body !== null && typeof body === 'object' && !Buffer.isBuffer(body);
  res.writeHead(code, { ...SEC_HEADERS, 'Content-Type': isObj ? 'application/json; charset=utf-8' : 'text/plain; charset=utf-8', ...headers });
  res.end(isObj ? JSON.stringify(body) : body);
}

function readJson(req, limit = 1024) {
  return new Promise((resolve, reject) => {
    let n = 0; const chunks = [];
    req.on('data', c => { n += c.length; if (n > limit) { if (n - c.length <= limit) { req.pause(); reject(Object.assign(new Error('too large'), { status: 413 })); } } else chunks.push(c); });
    req.on('end', () => { try { resolve(JSON.parse(Buffer.concat(chunks).toString('utf8') || 'null')); } catch { reject(Object.assign(new Error('bad json'), { status: 400 })); } });
    req.on('error', reject);
  });
}

/* ------------------------------------------------------------------ server */
export function createServer(opts = {}) {
  const cfg = { ...CONFIG, ...opts };
  const db = openDb(cfg.dataDir);
  const q = {
    get: db.prepare('SELECT name, elo, games, wins FROM ratings WHERE uid = ?'),
    top: db.prepare('SELECT name, elo, games, wins FROM ratings ORDER BY elo DESC, games DESC LIMIT ?'),
    put: db.prepare(`INSERT INTO ratings (uid, name, elo, games, wins, at) VALUES (?, ?, ?, ?, ?, ?)
      ON CONFLICT(uid) DO UPDATE SET name = excluded.name, elo = excluded.elo, games = excluded.games, wins = excluded.wins, at = excluded.at`),
  };
  const apiLimit = makeLimiter(120, 30);
  const putLimit = makeLimiter(20, 10);
  const wsLimit = makeLimiter(30, 10);                 // new connections per IP

  /* ---- rooms ---- */
  /** @type {Map<string, {name:string, peers:Map<string, any>}>} */
  const rooms = new Map();
  let nextId = 1;
  const newId = () => (nextId++).toString(36) + crypto.randomBytes(3).toString('hex');

  function leaveRoom(c) {
    const r = c.room; if (!r) return;
    c.room = null; r.peers.delete(c.id);
    for (const o of r.peers.values()) if (o.ws.readyState === 1) o.ws.send(JSON.stringify({ t: 'snap', p: {}, left: [c.id] }));
    if (!r.peers.size) rooms.delete(r.name);
  }

  const tick = setInterval(() => {
    for (const r of rooms.values()) {
      let dirty = null;
      for (const c of r.peers.values()) if (c.dirty) { (dirty ||= {})[c.id] = c.presence; c.dirty = false; }
      if (!dirty) continue;
      const msg = JSON.stringify({ t: 'snap', p: dirty });
      for (const c of r.peers.values()) {
        if (c.ws.readyState !== 1 || c.ws.bufferedAmount > 256 * 1024) continue;   // drop frames for a slow client instead of queueing
        c.ws.send(msg);
      }
    }
  }, cfg.tickMs);
  tick.unref();

  /* ---- http ---- */
  const server = http.createServer(async (req, res) => {
    try {
      const url = new URL(req.url, 'http://x');
      const p = url.pathname;
      if (p === '/healthz') return send(res, 200, { ok: true, rooms: rooms.size, players: [...rooms.values()].reduce((n, r) => n + r.peers.size, 0) }, { 'Cache-Control': 'no-store' });
      if (p.startsWith('/api/')) return await api(req, res, url);
      if (req.method !== 'GET' && req.method !== 'HEAD') return send(res, 405, 'method not allowed', { Allow: 'GET, HEAD' });
      return serveStatic(req, res, p);
    } catch (e) {
      if (!res.headersSent) {
        send(res, e.status || 500, { error: e.status ? e.message : 'server error' }, e.status === 413 ? { Connection: 'close' } : {});
        if (e.status === 413) res.on('finish', () => req.destroy());     // answer first, then drop the rest of the upload
      }
      if (!e.status) console.error('[http]', e);
    }
  });

  async function api(req, res, url) {
    const ip = clientIp(req);
    if (!apiLimit(ip)) return send(res, 429, { error: 'slow down' }, { 'Retry-After': '5' });
    const noStore = { 'Cache-Control': 'no-store' };
    const m = url.pathname.match(/^\/api\/ratings(?:\/([^/]+))?$/);
    if (!m) return send(res, 404, { error: 'not found' });
    const uid = m[1];

    if (!uid) {                                         // leaderboard: never exposes uids
      if (req.method !== 'GET') return send(res, 405, { error: 'method not allowed' });
      const limit = Math.max(1, Math.min(50, parseInt(url.searchParams.get('limit'), 10) || 10));
      return send(res, 200, { docs: q.top.all(limit).map(r => ({ name: r.name, elo: Math.round(r.elo), games: r.games, wins: r.wins })) }, noStore);
    }
    if (!UID_RE.test(uid)) return send(res, 400, { error: 'bad id' });

    if (req.method === 'GET') {
      const r = q.get.get(uid);
      return send(res, 200, r ? { exists: true, data: r } : { exists: false }, noStore);
    }
    if (req.method === 'PUT') {
      if (!putLimit(ip)) return send(res, 429, { error: 'slow down' }, { 'Retry-After': '30' });
      const b = await readJson(req);
      if (!b || typeof b !== 'object') return send(res, 400, { error: 'bad body' });
      const elo = +b.elo, games = Math.trunc(+b.games), wins = Math.trunc(+b.wins);
      if (![elo, games, wins].every(Number.isFinite)) return send(res, 400, { error: 'bad numbers' });
      const old = q.get.get(uid);
      // One match changes the Elo by at most +-32 (K in the client) and adds one game.
      // Reject anything else so the leaderboard cannot be edited with a single curl.
      if (old) {
        if (Math.abs(elo - old.elo) > 33 || games < old.games || games > old.games + 1 || wins < old.wins || wins > old.wins + 1 || wins > games)
          return send(res, 422, { error: 'implausible rating update' });
      } else if (elo < 100 || elo > 2500 || games !== 1 || wins < 0 || wins > 1) {
        return send(res, 422, { error: 'implausible first rating' });
      }
      if (elo < 100) return send(res, 422, { error: 'implausible rating update' });
      q.put.run(uid, cleanName(b.name), elo, games, wins, Date.now());
      return send(res, 200, { ok: true }, noStore);
    }
    return send(res, 405, { error: 'method not allowed' });
  }

  const root = cfg.publicDir + path.sep;
  function serveStatic(req, res, p) {
    let rel;
    try { rel = decodeURIComponent(p); } catch { return send(res, 400, 'bad path'); }
    if (rel.includes('\0')) return send(res, 400, 'bad path');
    if (rel.endsWith('/')) rel += 'index.html';
    const file = path.resolve(cfg.publicDir, '.' + path.posix.normalize('/' + rel));
    if (!file.startsWith(root)) return send(res, 403, 'forbidden');
    fs.stat(file, (err, st) => {
      if (err || !st.isFile()) return send(res, 404, 'not found');
      const ext = path.extname(file).toLowerCase();
      const immutable = rel.startsWith('/vendor/') || rel.startsWith('/fonts/');
      res.writeHead(200, {
        ...SEC_HEADERS,
        'Content-Type': MIME[ext] || 'application/octet-stream',
        'Content-Length': st.size,
        'Cache-Control': immutable ? 'public, max-age=31536000, immutable' : 'no-cache',
      });
      if (req.method === 'HEAD') return res.end();
      fs.createReadStream(file).on('error', () => res.destroy()).pipe(res);
    });
  }

  /* ---- websocket ---- */
  const wss = new WebSocketServer({ noServer: true, maxPayload: cfg.maxMsgBytes, perMessageDeflate: false });
  let conns = 0;

  server.on('upgrade', (req, socket, head) => {
    const url = new URL(req.url, 'http://x');
    const origin = req.headers.origin;
    const bad = url.pathname !== '/ws' ? '404 Not Found'
      : (cfg.allowedOrigins.length && origin && !cfg.allowedOrigins.includes(origin)) ? '403 Forbidden'
      : (conns >= cfg.maxConnections || !wsLimit(clientIp(req))) ? '429 Too Many Requests' : null;
    if (bad) { socket.write(`HTTP/1.1 ${bad}\r\nConnection: close\r\n\r\n`); return socket.destroy(); }
    wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws, req));
  });

  wss.on('connection', ws => {
    conns++;
    const c = { id: newId(), ws, room: null, presence: null, dirty: false, alive: true, tokens: cfg.msgPerSec, tAt: Date.now() };
    ws.send(JSON.stringify({ t: 'hello', id: c.id }));
    ws.on('pong', () => { c.alive = true; });

    ws.on('message', (data, isBinary) => {
      if (isBinary) return ws.close(1003, 'text only');
      const now = Date.now();
      c.tokens = Math.min(cfg.msgPerSec * 2, c.tokens + (now - c.tAt) * cfg.msgPerSec / 1000); c.tAt = now;
      if (c.tokens < 1) return;                       // silently drop floods
      c.tokens -= 1;
      let m; try { m = JSON.parse(data.toString('utf8')); } catch { return; }
      if (!m || typeof m !== 'object') return;

      if (m.t === 'join') {
        const name = String(m.room || '');
        if (!ROOM_RE.test(name)) return ws.send(JSON.stringify({ t: 'err', why: 'bad room code' }));
        if (c.room) leaveRoom(c);
        let r = rooms.get(name);
        if (!r) {
          if (rooms.size >= cfg.maxRooms) return ws.send(JSON.stringify({ t: 'err', why: 'too many rooms' }));
          r = { name, peers: new Map() }; rooms.set(name, r);
        }
        if (r.peers.size >= cfg.maxPlayers) return ws.send(JSON.stringify({ t: 'err', why: 'room full' }));
        c.room = r; c.presence = null; c.dirty = false; r.peers.set(c.id, c);
        const others = {}; for (const o of r.peers.values()) if (o !== c && o.presence) others[o.id] = o.presence;
        ws.send(JSON.stringify({ t: 'joined', room: name, id: c.id, p: others }));
      } else if (m.t === 'p') {
        if (!c.room || !m.d || typeof m.d !== 'object' || Array.isArray(m.d)) return;
        c.presence = m.d; c.dirty = true;             // latest state wins; the tick fans it out
      } else if (m.t === 'leave') {
        leaveRoom(c);
      }
    });

    ws.on('close', () => { conns--; leaveRoom(c); });
    ws.on('error', () => { });
    ws._c = c;
  });

  // Drop half-open sockets (phones that lost signal, tunnels that went away).
  const ping = setInterval(() => {
    for (const ws of wss.clients) {
      if (!ws._c.alive) { ws.terminate(); continue; }
      ws._c.alive = false; try { ws.ping(); } catch { }
    }
  }, 20000);
  ping.unref();

  server.closeAll = () => new Promise(resolve => {
    clearInterval(tick); clearInterval(ping);
    for (const ws of wss.clients) ws.terminate();
    server.close(() => { try { db.close(); } catch { } resolve(); });
  });
  server.rooms = rooms;
  return server;
}

/* ------------------------------------------------------------------- main */
if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const server = createServer();
  server.listen(CONFIG.port, CONFIG.host, () => console.log(`'Nduja Simulator listening on http://${CONFIG.host}:${CONFIG.port} (data: ${CONFIG.dataDir})`));
  const stop = () => { console.log('shutting down'); server.closeAll().then(() => process.exit(0)); setTimeout(() => process.exit(0), 3000).unref(); };
  process.on('SIGTERM', stop); process.on('SIGINT', stop);
}
