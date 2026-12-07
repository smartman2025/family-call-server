/**
 * Call App — Signaling Server (v2)
 * =================================
 * Free, open-source WebRTC signaling (the same approach Google Meet uses):
 * this server only forwards SDP offers/answers and ICE candidates between
 * peers. It NEVER sees or relays audio/video — media flows peer-to-peer
 * (DTLS-SRTP encrypted) once the handshake is done.
 *
 * v2 fixes (2026-12-07 — Mohamed's real two-phone test failed):
 *   1. PHONE NORMALIZATION (the root cause). v1 matched phone numbers by
 *      exact string equality, so "+96895272966" (registration) never
 *      matched "96895272966" / "95272966" (contact entry) and an invite
 *      to "1000742990" never matched a user registered as "01000742990".
 *      Result: contacts showed "غير متصل" and invites vanished silently
 *      into the offline queue — no ringing at all.
 *      Now every id is normalized on register AND on every lookup/routing
 *      decision (see normalizePhone / phonesMatch below).
 *   2. `lookup-user`: the app adds contacts by phone number ALONE — it
 *      asks the server for the registered name for a number and adds the
 *      contact with that name automatically.
 *   3. `GET /version.json` for the in-app update check.
 *
 * Normalization rule (shared with the web client, documented in
 * DIAGNOSIS.md):
 *   - strip every non-digit; a leading "00" is dropped ("00" = "+").
 *   - canonical form = digits only, e.g. "+96895272966" -> "96895272966",
 *     "0096895272966" -> "96895272966", "01000742990" -> "01000742990".
 *   - two numbers match when: canonical forms are equal, OR after
 *     dropping one trunk "0" from a number that starts with 0 they are
 *     equal ("01000742990" -> "1000742990" == tail of "201000742990"),
 *     OR one is a suffix of the other with the shorter side >= 8 digits
 *     ("95272966" is the tail of "96895272966").
 *   - suffix matching only ever picks a UNIQUE candidate; ambiguous
 *     matches are treated as "not found".
 *
 * Protocol (JSON over WebSocket):
 *   Client -> Server:
 *     { type: "register", name, id }                    // id = phone number
 *     { type: "list-users" }
 *     { type: "lookup-user", phone }                    // -> lookup-result
 *     { type: "call-invite", callId, to, kind, fromName }
 *     { type: "call-accept" | "call-decline" | "call-end", callId, to, from }
 *     { type: "peer-join", callId, to, fromName }
 *     { type: "offer" | "answer" | "ice", callId, to, sdp/candidate }
 *   Server -> Client:
 *     { type: "registered", id, name, online: [...] }   // id = canonical
 *     { type: "users", users: [{id, name}] }
 *     { type: "user-joined" | "user-left", user }
 *     { type: "lookup-result", phone, found, id?, name?, online? }
 *     { type: "invite-queued", callId, to }             // target offline
 *     { type: "call-invite" | "call-accept" | ... }      // forwarded
 *     { type: "error", message }
 *
 * Run:  npm install && node server.js        (PORT env var, default 3000)
 * Deploy: Render free tier from the GitHub repo smartman2025/family-call-server
 * (auto-deploy on push). This file lives at the REPO ROOT; the web client
 * is served from ./web (or ../web when run from the local server/ folder).
 */

const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const PORT = Number(process.env.PORT || 3000);
// Repo layout: server.js at root, web/ next to it. Local dev layout:
// server.js inside server/, web/ one level up.
const WEB_DIR = fs.existsSync(path.join(__dirname, 'web'))
  ? path.join(__dirname, 'web')
  : path.join(__dirname, '..', 'web');
// version.json lives next to server.js in the repo (repo root).
const VERSION_FILE = path.join(__dirname, 'version.json');

// ---- phone normalization (MUST match the web client's copy) ----
function normalizePhone(raw) {
  let d = String(raw || '').replace(/\D/g, '');
  if (d.startsWith('00')) d = d.slice(2);
  return d;
}
function trunkStripped(d) {
  return (d.startsWith('0') && d.length > 9) ? d.slice(1) : d;
}
function phonesMatch(a, b) {
  const na = normalizePhone(a), nb = normalizePhone(b);
  if (!na || !nb) return false;
  if (na === nb) return true;
  const ta = trunkStripped(na), tb = trunkStripped(nb);
  if (ta === tb) return true;
  const short = ta.length <= tb.length ? ta : tb;
  const long = ta.length <= tb.length ? tb : ta;
  return short.length >= 8 && long.endsWith(short);
}

// ---- tiny static file server for the web client (no build step) ----
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json',
  '.png': 'image/png',
  '.svg': 'image/svg+xml',
};

const httpServer = http.createServer((req, res) => {
  const urlPath = decodeURIComponent(req.url.split('?')[0]);
  // In-app update check: serve version.json from the repo root.
  if (urlPath === '/version.json') {
    fs.readFile(VERSION_FILE, (err, data) => {
      if (err) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        return res.end(JSON.stringify({ versionCode: 1, versionName: '1.0', apkUrl: 'https://github.com/smartman2025/family-call-server/raw/main/family-call-app-v1.apk' }));
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(data);
    });
    return;
  }
  let filePath = path.join(WEB_DIR, urlPath === '/' ? 'index.html' : urlPath);
  // Safety: never escape the web directory.
  if (!filePath.startsWith(WEB_DIR)) { res.writeHead(403); return res.end('Forbidden'); }
  fs.readFile(filePath, (err, data) => {
    if (err) { res.writeHead(404, { 'Content-Type': 'text/plain' }); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(filePath)] || 'application/octet-stream' });
    res.end(data);
  });
});

// ---- WebSocket signaling ----
const wss = new WebSocket.Server({ server: httpServer });

// canonical id -> { ws, id (canonical), displayId (as typed), name }
const users = new Map();

// Pending call invites for users who are offline when the call is placed.
// Delivered when they register again — this is what lets a call accepted
// on the lock screen (native UI) reach the web client after it restarts.
const pendingInvites = new Map(); // canonical targetId -> [msg, ...]

function send(ws, obj) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
}

// Find a registered user by ANY format of their number: exact canonical
// match first, then a UNIQUE suffix match. Ambiguous -> null.
function findUser(raw) {
  const canon = normalizePhone(raw);
  if (!canon) return null;
  if (users.has(canon)) return users.get(canon);
  const cands = [...users.values()].filter(u => phonesMatch(u.id, canon));
  return cands.length === 1 ? cands[0] : null;
}

function broadcastUsers() {
  const list = [...users.values()].map(u => ({ id: u.id, name: u.name }));
  for (const u of users.values()) send(u.ws, { type: 'users', users: list });
}

wss.on('connection', (ws) => {
  let myId = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return send(ws, { type: 'error', message: 'Bad JSON' }); }

    switch (msg.type) {
      case 'register': {
        // id: phone number in ANY format; stored canonical so every
        // spelling of the same number reaches the same user.
        const id = normalizePhone(msg.id);
        const name = String(msg.name || '').trim() || id;
        if (!id) return send(ws, { type: 'error', message: 'register needs an id' });
        if (users.has(id) && users.get(id).ws !== ws) {
          return send(ws, { type: 'error', message: 'This id is already online on another device' });
        }
        myId = id;
        users.set(id, { ws, id, name });
        console.log(`[register] ${name} (${id})`);
        send(ws, { type: 'registered', id, name, online: [...users.values()].map(u => ({ id: u.id, name: u.name })) });
        // Deliver any call invites that arrived while this user was offline.
        const queued = pendingInvites.get(id) || [];
        pendingInvites.delete(id);
        queued.forEach(m => send(ws, m));
        if (queued.length) console.log(`[register] delivered ${queued.length} queued invite(s) to ${id}`);
        broadcastUsers();
        for (const u of users.values()) if (u.id !== id) send(u.ws, { type: 'user-joined', user: { id, name } });
        break;
      }
      case 'list-users':
        send(ws, { type: 'users', users: [...users.values()].map(u => ({ id: u.id, name: u.name })) });
        break;
      case 'lookup-user': {
        // Add-contact by phone number alone: return the registered name.
        const q = normalizePhone(msg.phone);
        const u = findUser(msg.phone);
        send(ws, {
          type: 'lookup-result',
          phone: q,
          found: !!u,
          id: u ? u.id : undefined,
          name: u ? u.name : undefined,
          online: !!u,
        });
        break;
      }
      case 'call-invite': {
        // Queue the invite if the target is offline — delivered on register.
        const target = findUser(msg.to);
        if (!target) {
          const key = normalizePhone(msg.to);
          const list = pendingInvites.get(key) || [];
          list.push({ ...msg, from: myId || msg.from });
          pendingInvites.set(key, list.slice(-5)); // keep last 5
          return send(ws, { type: 'invite-queued', callId: msg.callId, to: msg.to });
        }
        send(target.ws, { ...msg, from: myId || msg.from });
        break;
      }
      case 'call-accept':
      case 'call-decline':
      case 'call-end':
      case 'peer-join':
      case 'offer':
      case 'answer':
      case 'ice': {
        // Forward to the target peer, untouched (SDP/ICE are opaque here).
        const target = findUser(msg.to);
        if (!target) return send(ws, { type: 'error', message: `User ${msg.to} is offline` });
        send(target.ws, { ...msg, from: myId || msg.from });
        break;
      }
      default:
        send(ws, { type: 'error', message: `Unknown message type: ${msg.type}` });
    }
  });

  ws.on('close', () => {
    if (myId && users.get(myId)?.ws === ws) {
      const { name } = users.get(myId);
      users.delete(myId);
      console.log(`[leave] ${name} (${myId})`);
      broadcastUsers();
      for (const u of users.values()) send(u.ws, { type: 'user-left', user: { id: myId, name } });
    }
  });
});

httpServer.listen(PORT, () => {
  console.log(`Call App signaling server running on http://localhost:${PORT}`);
  console.log('Web client served from / — open it in two tabs/devices to test a call.');
  console.log('Signaling only: SDP/ICE metadata passes through; media is peer-to-peer (DTLS-SRTP).');
});
