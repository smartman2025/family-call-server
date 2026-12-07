/**
 * Call App — Signaling Server (v1)
 * =================================
 * Free, open-source WebRTC signaling (the same approach Google Meet uses):
 * this server only forwards SDP offers/answers and ICE candidates between
 * peers. It NEVER sees or relays audio/video — media flows peer-to-peer
 * (DTLS-SRTP encrypted) once the handshake is done.
 *
 * Protocol (JSON over WebSocket):
 *   Client -> Server:
 *     { type: "register", name: "Mohamed", id: "9689..." }   // join with a display name + phone-style id
 *     { type: "list-users" }                                 // ask for online contacts
 *     { type: "call-invite", callId, to, kind: "audio"|"video", from, fromName }
 *     { type: "call-accept", callId, to, from }               // callee accepts
 *     { type: "call-decline", callId, to, from, reason? }
 *     { type: "call-end", callId, to, from }
 *     { type: "offer", callId, to, from, sdp }               // WebRTC SDP offer
 *     { type: "answer", callId, to, from, sdp }
 *     { type: "ice", callId, to, from, candidate }
 *   Server -> Client:
 *     { type: "registered", id, name, online: [...] }
 *     { type: "users", users: [{id, name}] }                  // online contacts (BOTIM-style list)
 *     { type: "user-joined" | "user-left", user }
 *     { type: "call-invite", ... }  (forwarded to callee)
 *     { type: "call-accept" | "call-decline" | "call-end", ... }
 *     { type: "offer" | "answer" | "ice", ... }               // forwarded to the target peer
 *     { type: "error", message }
 *
 * Group calls (v1): mesh. The caller invites several contacts to the same
 * callId; every participant opens a peer connection to every other
 * participant. Works well for 2–6 people. For larger groups the upgrade
 * path is an SFU (e.g. LiveKit or mediasoup) — see README.
 *
 * Run:  npm install && node server.js        (PORT env var, default 3000)
 * Free hosting: Render free tier, Railway, Fly.io, or any always-on machine.
 * The server also serves the web client from ../web so one deployment is
 * enough for a quick test: open http://localhost:3000
 */

const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const PORT = Number(process.env.PORT || 3000);
const WEB_DIR = path.join(__dirname, '..', 'web');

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

// id -> { ws, name, id }
const users = new Map();

// Pending call invites for users who are offline when the call is placed.
// Delivered when they register again — this is what lets a call accepted
// on the lock screen (native UI) reach the web client after it restarts.
const pendingInvites = new Map(); // targetId -> [msg, ...]

function send(ws, obj) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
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
        // id: phone-style identifier chosen by the user (e.g. their number);
        // name: display name shown to contacts.
        const id = String(msg.id || '').trim();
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
      case 'call-invite': {
        // Queue the invite if the target is offline — delivered on register.
        const target = users.get(String(msg.to || ''));
        if (!target) {
          const list = pendingInvites.get(String(msg.to)) || [];
          list.push({ ...msg, from: myId || msg.from });
          pendingInvites.set(String(msg.to), list.slice(-5)); // keep last 5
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
        const target = users.get(String(msg.to || ''));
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
