/* 'Nduja Simulator: network adapter.
 *
 * The game was written against the capabilities Claude offers to artifacts
 * (window.claude.use('room' | 'db' | 'user')). Outside Claude those do not exist, so this file
 * provides the same three objects on top of this project's own server:
 *   room -> WebSocket relay at /ws        (presence = the player's state, fanned out ~15/s)
 *   db   -> REST at /api/ratings          (Elo leaderboard)
 *   user -> a random id kept in localStorage
 * When the page runs inside Claude (window.claude already exists) nothing here is installed.
 */
(function () {
  'use strict';
  if (window.claude && typeof window.claude.use === 'function') return;

  var WS_URL = new URL('ws', document.baseURI); WS_URL.protocol = WS_URL.protocol === 'https:' ? 'wss:' : 'ws:';
  var API = new URL('api/', document.baseURI).href;
  var JOIN_TIMEOUT = 8000, MAX_RETRIES = 12;

  /* ------------------------------------------------------------- user id */
  function makeUid() {
    var a = new Uint8Array(16);
    if (window.crypto && crypto.getRandomValues) crypto.getRandomValues(a); else for (var i = 0; i < 16; i++) a[i] = Math.random() * 256;
    return Array.prototype.map.call(a, function (b) { return ('0' + b.toString(16)).slice(-2); }).join('');
  }
  var memUid = null;
  function userId() {
    try {
      var v = localStorage.getItem('nduja-uid');
      if (!v || !/^[A-Za-z0-9_-]{16,64}$/.test(v)) { v = makeUid(); localStorage.setItem('nduja-uid', v); }
      return v;
    } catch (e) { return memUid || (memUid = makeUid()); }
  }

  /* ---------------------------------------------------------------- room */
  function joinRoom(rawName) {
    var code = String(rawName || '').replace(/^nduja-/, '');       // the prefix only namespaces rooms inside Claude
    var peers = Object.create(null);     // id -> presence of the other players
    var subs = [];
    var me = '', mine = null, ws = null, closed = false, retries = 0, retryTimer = 0;

    function emit(joined, left) {
      var ch = { joined: joined, left: left };
      subs.slice().forEach(function (f) { try { f(ch); } catch (e) { } });
    }
    function dropAll() {
      var left = Object.keys(peers).map(function (id) { return { peer: id }; });
      peers = Object.create(null);
      if (left.length) emit([], left);
    }
    function sendRaw(o) { if (ws && ws.readyState === 1) { try { ws.send(JSON.stringify(o)); } catch (e) { } } }

    var room = {
      status: 'connecting',
      peers: function () {
        var list = [];
        if (me) list.push({ peer: me, sameTab: true, kind: 'user', presence: mine });
        for (var id in peers) list.push({ peer: id, sameTab: false, kind: 'user', presence: peers[id] });
        return list;
      },
      presence: function (obj) {
        mine = obj;
        if (obj && obj.ar === null) sendRaw({ t: 'leave' }); else sendRaw({ t: 'p', d: obj });
        return Promise.resolve();
      },
      onPeers: function (f) { subs.push(f); return function () { var i = subs.indexOf(f); if (i >= 0) subs.splice(i, 1); }; },
      leave: function () {
        closed = true; clearTimeout(retryTimer); room.status = 'closed';
        sendRaw({ t: 'leave' });
        try { ws.close(1000); } catch (e) { }
        peers = Object.create(null); subs = []; me = '';
      },
    };

    function connect() {
      return new Promise(function (resolve, reject) {
        var settled = false;
        function fail(why) { if (settled) return; settled = true; reject(new Error(why)); }
        var timer = setTimeout(function () { fail('il server non risponde'); try { sock.close(); } catch (e) { } }, JOIN_TIMEOUT);
        var sock;
        try { sock = new WebSocket(WS_URL.href); } catch (e) { clearTimeout(timer); return fail('WebSocket non disponibile'); }
        ws = sock;

        sock.onmessage = function (ev) {
          var m; try { m = JSON.parse(ev.data); } catch (e) { return; }
          if (sock !== ws) return;
          if (m.t === 'hello') { sock.send(JSON.stringify({ t: 'join', room: code })); }
          else if (m.t === 'joined') {
            me = m.id; retries = 0; sock._open = true; room.status = 'open';
            peers = Object.create(null);
            var joined = [];
            for (var id in m.p) { if (id !== me) { peers[id] = m.p[id]; joined.push({ peer: id, presence: m.p[id] }); } }
            if (joined.length) emit(joined, []);
            if (mine && !(mine.ar === null)) sendRaw({ t: 'p', d: mine });    // after a reconnect, re-announce ourselves at once
            if (!settled) { settled = true; clearTimeout(timer); resolve(room); }
          }
          else if (m.t === 'snap') {
            var joinedNow = [], leftNow = [];
            if (m.p) for (var k in m.p) { if (k === me) continue; if (!(k in peers)) joinedNow.push({ peer: k, presence: m.p[k] }); peers[k] = m.p[k]; }
            if (m.left) m.left.forEach(function (id) { if (id in peers) { delete peers[id]; leftNow.push({ peer: id }); } });
            if (joinedNow.length || leftNow.length) emit(joinedNow, leftNow);
          }
          else if (m.t === 'err') { fail(m.why === 'room full' ? 'la stanza è piena' : m.why === 'bad room code' ? 'codice stanza non valido' : String(m.why || 'errore')); try { sock.close(); } catch (e) { } }
        };
        sock.onerror = function () { };
        sock.onclose = function () {
          clearTimeout(timer);
          if (sock !== ws) return;
          if (!sock._open) return fail('connessione rifiutata o interrotta');   // never got in: the caller handles it
          if (closed) return;
          // Lost the connection mid-game: keep playing, retry quietly with backoff.
          room.status = 'reconnecting'; dropAll(); me = '';
          scheduleRetry();
        };
      });
    }
    function scheduleRetry() {
      if (closed || retries >= MAX_RETRIES) { room.status = 'closed'; return; }
      retries++;
      retryTimer = setTimeout(function () { connect().catch(scheduleRetry); }, Math.min(8000, 400 * Math.pow(2, retries)));
    }

    return connect().then(function () { return room; });
  }

  /* ------------------------------------------------------------------ db */
  function http(method, path, body) {
    return fetch(API + path, {
      method: method, cache: 'no-store',
      headers: body ? { 'Content-Type': 'application/json' } : undefined,
      body: body ? JSON.stringify(body) : undefined,
    }).then(function (r) {
      if (!r.ok) throw new Error('HTTP ' + r.status);
      return r.json();
    });
  }
  function snap(data) { return { exists: !!data, data: function () { return data || undefined; } }; }
  var db = {
    doc: function (path) {
      var p = String(path).split('/');
      if (p[0] !== 'ratings' || !p[1]) throw new Error('unsupported path: ' + path);
      var id = encodeURIComponent(p[1]);
      return {
        get: function () { return http('GET', 'ratings/' + id).then(function (r) { return snap(r.exists ? r.data : null); }); },
        set: function (d) { return http('PUT', 'ratings/' + id, { name: d.name, elo: d.elo, games: d.games, wins: d.wins }); },
      };
    },
    collection: function (name) {
      if (name !== 'ratings') throw new Error('unsupported collection: ' + name);
      var limit = 10;
      var qry = {
        orderBy: function () { return qry; },          // the server always sorts by Elo, highest first
        limit: function (n) { limit = n; return qry; },
        get: function () {
          return http('GET', 'ratings?limit=' + encodeURIComponent(limit)).then(function (r) {
            var docs = (r.docs || []).map(function (v) { return { data: function () { return v; } }; });
            return { empty: !docs.length, docs: docs };
          });
        },
      };
      return qry;
    },
  };
  var user = { id: function () { return Promise.resolve(userId()); } };

  /* ------------------------------------------------------------- install */
  window.claude = {
    use: function (name) {
      if (name === 'room') return Promise.resolve({ join: joinRoom, __nduja: true });
      if (name === 'db') return Promise.resolve(db);
      if (name === 'user') return Promise.resolve(user);
      return Promise.resolve(null);
    },
  };
})();
