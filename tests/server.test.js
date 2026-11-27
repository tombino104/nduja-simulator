import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocket } from 'ws';
import { createServer } from '../server/server.js';

const publicDir = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'public');
const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'nduja-'));
const server = createServer({ dataDir, publicDir, maxPlayers: 3, tickMs: 20, msgPerSec: 200 });
await new Promise(r => server.listen(0, '127.0.0.1', r));
const base = `127.0.0.1:${server.address().port}`;
test.after(async () => { await server.closeAll(); fs.rmSync(dataDir, { recursive: true, force: true }); });

const sleep = ms => new Promise(r => setTimeout(r, ms));
function client() {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`ws://${base}/ws`); const c = { ws, msgs: [], id: null };
    ws.on('message', d => { const m = JSON.parse(d); c.msgs.push(m); if (m.t === 'hello') c.id = m.id; });
    ws.on('open', () => resolve(c)); ws.on('error', reject);
  });
}
const waitFor = async (fn, ms = 1500) => { const t = Date.now(); while (Date.now() - t < ms) { const v = fn(); if (v) return v; await sleep(10); } throw new Error('timeout'); };
const join = async (c, room) => { c.ws.send(JSON.stringify({ t: 'join', room })); return waitFor(() => c.msgs.find(m => m.t === 'joined' || m.t === 'err')); };

test('static files, healthz, traversal and method guard', async () => {
  let r = await fetch(`http://${base}/`); assert.equal(r.status, 200); assert.match(await r.text(), /Nduja/);
  r = await fetch(`http://${base}/vendor/three.min.js`); assert.equal(r.status, 200); assert.match(r.headers.get('cache-control'), /immutable/);
  r = await fetch(`http://${base}/fonts/fonts.css`); assert.equal(r.status, 200);
  r = await fetch(`http://${base}/healthz`); assert.equal((await r.json()).ok, true);
  r = await fetch(`http://${base}/..%2f..%2fetc/passwd`); assert.ok([400, 403, 404].includes(r.status));
  r = await fetch(`http://${base}/%2e%2e/package.json`); assert.ok([403, 404].includes(r.status));
  r = await fetch(`http://${base}/nope`); assert.equal(r.status, 404);
  r = await fetch(`http://${base}/`, { method: 'POST' }); assert.equal(r.status, 405);
});

test('presence is relayed between players of the same room only', async () => {
  const a = await client(), b = await client(), x = await client();
  const ja = await join(a, 'room-1'); assert.equal(ja.t, 'joined'); assert.deepEqual(ja.p, {});
  await join(x, 'other');
  a.ws.send(JSON.stringify({ t: 'p', d: { ar: 1, x: 1.5 } }));
  await sleep(60);
  const jb = await join(b, 'room-1'); assert.deepEqual(jb.p, { [a.id]: { ar: 1, x: 1.5 } });   // late joiner gets current state
  b.ws.send(JSON.stringify({ t: 'p', d: { ar: 1, x: 9 } }));
  const snap = await waitFor(() => a.msgs.find(m => m.t === 'snap' && m.p && m.p[b.id]));
  assert.equal(snap.p[b.id].x, 9);
  assert.equal(x.msgs.filter(m => m.t === 'snap').length, 0);                               // other room hears nothing
  b.ws.close();
  const left = await waitFor(() => a.msgs.find(m => m.t === 'snap' && m.left && m.left.includes(b.id)));
  assert.ok(left);
  a.ws.close(); x.ws.close();
});

test('room limits, bad codes, junk and oversize frames', async () => {
  const cs = await Promise.all([client(), client(), client(), client()]);
  for (let i = 0; i < 3; i++) assert.equal((await join(cs[i], 'full')).t, 'joined');
  const r = await join(cs[3], 'full'); assert.equal(r.t, 'err'); assert.equal(r.why, 'room full');
  const bad = await client(); const e = await join(bad, 'Bad Code!'); assert.equal(e.why, 'bad room code');
  cs[0].ws.send('not json'); cs[0].ws.send(JSON.stringify({ t: 'p', d: [1, 2] })); cs[0].ws.send(JSON.stringify({ t: 'p', d: 'x' }));
  await sleep(60);
  assert.equal(cs[0].ws.readyState, WebSocket.OPEN);                                         // junk is ignored, not fatal
  const big = await client(); await join(big, 'big');
  const closed = new Promise(res => big.ws.on('close', res));
  big.ws.send(JSON.stringify({ t: 'p', d: { pad: 'x'.repeat(10000) } }));
  await closed;                                                                              // ws maxPayload closes the socket
  [...cs, bad].forEach(c => c.ws.close());
});

const uid = 'a'.repeat(32), put = (id, body) => fetch(`http://${base}/api/ratings/${id}`, { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
test('ratings: create, update within one match, reject implausible edits, leaderboard hides ids', async () => {
  let r = await fetch(`http://${base}/api/ratings/${uid}`); assert.equal((await r.json()).exists, false);
  r = await put(uid, { name: '<b>Peppino</b>', elo: 1012, games: 1, wins: 1 }); assert.equal(r.status, 200);
  r = await fetch(`http://${base}/api/ratings/${uid}`); const j = await r.json(); assert.equal(j.exists, true); assert.equal(j.data.name, 'bPeppino/b'); assert.equal(j.data.elo, 1012);
  assert.equal((await put(uid, { name: 'P', elo: 1030, games: 2, wins: 2 })).status, 200);
  assert.equal((await put(uid, { name: 'P', elo: 3000, games: 3, wins: 3 })).status, 422);   // +1970 elo
  assert.equal((await put(uid, { name: 'P', elo: 1040, games: 9, wins: 3 })).status, 422);   // 7 games at once
  assert.equal((await put(uid, { name: 'P', elo: 1040, games: 3, wins: 9 })).status, 422);
  assert.equal((await put(uid, { name: 'P', elo: 'x', games: 3, wins: 3 })).status, 400);
  assert.equal((await put('short', { name: 'P', elo: 1000, games: 1, wins: 0 })).status, 400);
  assert.equal((await put('b'.repeat(32), { name: 'Cheat', elo: 99999, games: 1, wins: 1 })).status, 422);
  assert.equal((await put('c'.repeat(32), { name: 'Low', elo: 990, games: 1, wins: 0 })).status, 200);
  const top = await (await fetch(`http://${base}/api/ratings?limit=5`)).json();
  assert.deepEqual(top.docs.map(d => d.name), ['P', 'Low']);
  assert.ok(top.docs.every(d => !('uid' in d)));
  const huge = await put(uid, { pad: 'x'.repeat(5000) }); assert.equal(huge.status, 413);
});
