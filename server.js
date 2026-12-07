/**
 * Call App — Signaling Server (v4)
 * =================================
 * Free, open-source WebRTC signaling (the same approach Google Meet uses):
 * this server only forwards SDP offers/answers and ICE candidates between
 * peers. It NEVER sees or relays audio/video — media flows peer-to-peer
 * (DTLS-SRTP encrypted) once the handshake is done.
 *
 * v4 changes (2026-12-07 — v1.2.3):
 *   1. LAST LOGIN WINS: registering an id that is already online no
 *      longer fails with "This id is already online on another device".
 *      The old socket is told ({ type:"logged-in-elsewhere" }) and
 *      disconnected, and the new registration is accepted. A user must
 *      NEVER be locked out of his own number by a stale session (a
 *      phone whose app was killed/uninstalled never sends a close
 *      frame, so the old session used to block re-login forever).
 *   2. HEARTBEAT TIMEOUT: the app sends a heartbeat every 30s; any
 *      socket silent for > 90s is dropped, so dead sessions cannot
 *      pile up. The client auto-reconnects, so a live user is not
 *      harmed by this.
 *
 * v5 changes (2026-12-07 — TalkTalk v1.2.5, locked-phone calls):
 *   1. FCM TOKEN LOOKUP IS SUFFIX-AWARE: the token is stored under the
 *      canonical id from register, but the caller may dial a shorter
 *      spelling (95272966 vs +96895272966) — an exact-only lookup
 *      missed the push and the locked phone never rang. findToken()
 *      mirrors findUser()'s unique-suffix rule.
 *   2. `invite-queued` now says whether the callee's phone was woken
 *      with an FCM push (fcmSent), so the caller can keep ringing
 *      instead of giving up with "offline".
 *   3. `call-end` drops any queued invite for that callId, so a call
 *      the caller already abandoned can never ring (or connect) later
 *      — the "line opened by itself" fix, server side.
 *   4. QUEUED INVITES/MESSAGES DELIVER BY ANY SPELLING: takePending()
 *      suffix-matches pending queue keys on register — an invite dialed
 *      as '95272966' now reaches a phone registered as '96895272966'
 *      (before this, the exact-only lookup silently dropped it).
 *
 * v6 changes (2026-12-07 — TalkTalk v1.2.11, locked-phone diagnosis):
 *   Three stacked breaks, all proven on Mohamed's phones 20:47 +04:
 *   1. TOKENS + QUEUES WERE MEMORY-ONLY: every Render deploy and every
 *      free-tier sleep wiped deviceTokens / pendingInvites /
 *      pendingMessages. After the 20:39 deploy neither phone had a
 *      token, so a locked phone could not be woken at all. Now the
 *      three maps are written to server-state.json on every change
 *      (debounced) and reloaded on boot, and flushed synchronously on
 *      SIGTERM/SIGINT. The file holds FCM device tokens — NEVER commit
 *      it to the public repo (see .gitignore). Honest caveat: Render's
 *      free tier uses an ephemeral filesystem, so a fresh deploy from
 *      git still starts with an empty file; the durable guarantee is
 *      the CLIENT re-registering its token on every wake/reconnect
 *      (app.js v1.2.11) — the disk file covers process restarts inside
 *      one deploy and narrows the token-less window to seconds.
 *   2. ZOMBIE SOCKETS: a locked phone's WebView pauses (no heartbeat),
 *      but the server still listed it online for up to 90s and sent
 *      call-invites / chat live into the paused WebView — lost forever,
 *      no ack, no queue, no FCM. Now a user is treated as unreachable
 *      (queue + FCM) if silent for > 45s even though the socket is
 *      still open, and the users list only shows reachable users.
 *   3. CHAT HAD NO WAKE PATH: sendFcmPush was only called for
 *      call-invites. An offline/zombie chat target now also gets a
 *      data-only push ({type:'chat-message'}) and the Android service
 *      posts a normal notification for it.
 *
 * v3 changes (2026-12-07 — Messenger-style UI, v1.2):
 *   1. `chat-message`: text-message relay between family contacts.
 *      { type:"chat-message", to, text, msgId, ts, fromName }
 *      Delivered live when the target is online; stored (last 50 per
 *      target) and delivered on register when offline — same pattern as
 *      the pending call invites. Sender gets `chat-queued` when the
 *      target is offline, `chat-sent` when it was delivered live.
 *   2. LAST SEEN: the server tracks every user's last-seen timestamp
 *      (updated on register, on every message, on heartbeat, and on
 *      disconnect). The `users` list and `lookup-result` carry
 *      `lastSeen` (epoch ms) so the app can show "متصل الآن" or
 *      "آخر ظهور منذ …".
 *   3. FCM WAKE-UP (calls with the phone locked / app not open):
 *      the app sends { type:"register-token", token } (its Firebase
 *      device token). When a call invite arrives for an OFFLINE user
 *      who has a token, the server sends a Firebase data push
 *      (HTTP v1 API) that wakes the phone and shows the full-screen
 *      incoming-call UI. The Firebase service-account key comes from
 *      the env var FCM_SERVICE_ACCOUNT_JSON (or the file named by
 *      FCM_SERVICE_ACCOUNT_FILE) — NEVER committed to the repo.
 *      Without it, FCM is skipped silently and only the WS path works.
 *   4. Everything from v2 kept: phone normalization, `lookup-user`,
 *      `GET /version.json`, offline invite queue.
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
 *     { type: "chat-message", to, text, msgId, ts, fromName }
 *            -> forwarded as chat-message; sender gets chat-sent / chat-queued
 *     { type: "call-invite", callId, to, kind, fromName }
 *     { type: "call-accept" | "call-decline" | "call-end", callId, to, from }
 *     { type: "peer-join", callId, to, fromName }
 *     { type: "offer" | "answer" | "ice", callId, to, sdp/candidate }
 *   Server -> Client:
 *     { type: "registered", id, name, online: [...] }   // id = canonical
 *     { type: "users", users: [{id, name}] }
 *     { type: "user-joined" | "user-left", user }
 *     { type: "lookup-result", phone, found, id?, name?, online? }
 *     { type: "chat-message", from, fromName, text, msgId, ts }
 *     { type: "chat-sent" | "chat-queued", msgId, to }
 *     { type: "invite-queued", callId, to }             // target offline
 *     { type: "call-invite" | "call-accept" | ... }      // forwarded
 *     { type: "logged-in-elsewhere" }                    // this number just logged in elsewhere; stop reconnecting
 *     { type: "error", message }
 *
 * Run:  npm install && node server.js        (PORT env var, default 3000)
 * Deploy: Render free tier from the GitHub repo smartman2025/family-call-server
 * (auto-deploy on push). This file lives at the REPO ROOT; the web client
 * is served from ./web (or ../web when run from the local server/ folder).
 */

const http = require('http');
const https = require('https');
const crypto = require('crypto');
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

// ---- durable state (v1.2.11) — deviceTokens + queues survive restarts ----
// The three maps below used to live only in memory: every Render deploy
// and every free-tier sleep wiped them, so after a deploy no phone had
// an FCM token and a locked phone could not be woken at all. Now every
// change is written (debounced 200ms) to server-state.json next to
// server.js and reloaded on boot; SIGTERM/SIGINT flush synchronously
// (Render kills the process on deploy/sleep, so a trailing write would
// otherwise be lost). A missing or corrupt file starts empty — never
// crash the boot for it. The file holds FCM device tokens: NEVER commit
// it to the public repo (see .gitignore) and never upload it to GitHub.
const STATE_FILE = path.join(__dirname, 'server-state.json');
let _stateSaveTimer = null;
function saveStateNow() {
  try {
    fs.writeFileSync(STATE_FILE, JSON.stringify({
      deviceTokens: [...deviceTokens.entries()],
      pendingInvites: [...pendingInvites.entries()],
      pendingMessages: [...pendingMessages.entries()],
    }));
  } catch (e) { console.log('[state] save failed:', e.message); }
}
function saveState() {
  // Debounce: register storms after a deploy can mutate the maps many
  // times in one burst — a single trailing write is enough.
  if (_stateSaveTimer) return;
  _stateSaveTimer = setTimeout(() => { _stateSaveTimer = null; saveStateNow(); }, 200);
}
function loadState() {
  try {
    if (!fs.existsSync(STATE_FILE)) return;
    const s = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
    if (Array.isArray(s.deviceTokens)) s.deviceTokens.forEach(([k, v]) => { if (k && v) deviceTokens.set(k, v); });
    if (Array.isArray(s.pendingInvites)) s.pendingInvites.forEach(([k, v]) => { if (k && Array.isArray(v)) pendingInvites.set(k, v); });
    if (Array.isArray(s.pendingMessages)) s.pendingMessages.forEach(([k, v]) => { if (k && Array.isArray(v)) pendingMessages.set(k, v); });
    console.log(`[state] loaded ${deviceTokens.size} token(s), ${pendingInvites.size} queued invite key(s), ${pendingMessages.size} queued message key(s)`);
  } catch (e) { console.log('[state] load failed (starting empty):', e.message); }
}
process.on('SIGTERM', () => { saveStateNow(); process.exit(0); });
process.on('SIGINT', () => { saveStateNow(); process.exit(0); });

// ---- FCM push (wake a locked phone / closed app for an incoming call) ----
// Service-account key from env (NEVER committed):
//   FCM_SERVICE_ACCOUNT_JSON = the whole JSON key as a string, or
//   FCM_SERVICE_ACCOUNT_FILE = path to the JSON key file.
// Without it, FCM is skipped silently (WS-only calling still works).
let fcmServiceAccount = null;
try {
  if (process.env.FCM_SERVICE_ACCOUNT_JSON) fcmServiceAccount = JSON.parse(process.env.FCM_SERVICE_ACCOUNT_JSON);
  else if (process.env.FCM_SERVICE_ACCOUNT_FILE) fcmServiceAccount = JSON.parse(fs.readFileSync(process.env.FCM_SERVICE_ACCOUNT_FILE, 'utf8'));
} catch (e) { console.log('[fcm] service account not usable:', e.message); }
if (fcmServiceAccount) console.log('[fcm] service account loaded for project', fcmServiceAccount.project_id);

let fcmAccessToken = null, fcmAccessTokenExp = 0;
function fcmGetAccessToken() {
  return new Promise((resolve, reject) => {
    if (!fcmServiceAccount) return reject(new Error('no service account'));
    if (fcmAccessToken && Date.now() < fcmAccessTokenExp - 60000) return resolve(fcmAccessToken);
    const header = Buffer.from(JSON.stringify({ alg: 'RS256', typ: 'JWT' })).toString('base64url');
    const now = Math.floor(Date.now() / 1000);
    const claims = {
      iss: fcmServiceAccount.client_email,
      scope: 'https://www.googleapis.com/auth/firebase.messaging',
      aud: 'https://oauth2.googleapis.com/token',
      iat: now, exp: now + 3600,
    };
    const payload = Buffer.from(JSON.stringify(claims)).toString('base64url');
    const toSign = `${header}.${payload}`;
    const sign = crypto.createSign('RSA-SHA256');
    sign.update(toSign);
    const sig = sign.sign(fcmServiceAccount.private_key, 'base64url');
    const jwt = `${toSign}.${sig}`;
    const body = `grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&assertion=${encodeURIComponent(jwt)}`;
    const req = https.request({
      hostname: 'oauth2.googleapis.com', path: '/token', method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded', 'Content-Length': Buffer.byteLength(body) },
    }, (res) => {
      let data = '';
      res.on('data', c => data += c);
      res.on('end', () => {
        try {
          const j = JSON.parse(data);
          if (!j.access_token) return reject(new Error('token exchange failed: ' + data.slice(0, 200)));
          fcmAccessToken = j.access_token;
          fcmAccessTokenExp = Date.now() + (j.expires_in || 3600) * 1000;
          resolve(fcmAccessToken);
        } catch (e) { reject(e); }
      });
    });
    req.on('error', reject);
    req.write(body);
    req.end();
  });
}

// Send a data-only FCM push to one device token. Data-only (no
// notification payload) so the app itself decides how to wake: the
// Android CallMessagingService opens the full-screen incoming-call UI.
async function sendFcmPush(token, data) {
  if (!fcmServiceAccount || !token) return false;
  try {
    const access = await fcmGetAccessToken();
    const body = JSON.stringify({
      message: {
        token,
        data: Object.fromEntries(Object.entries(data).map(([k, v]) => [k, String(v)])),
        android: { priority: 'HIGH' },
      },
    });
    const res = await new Promise((resolve, reject) => {
      const req = https.request({
        hostname: 'fcm.googleapis.com',
        path: `/v1/projects/${fcmServiceAccount.project_id}/messages:send`,
        method: 'POST',
        headers: {
          'Authorization': 'Bearer ' + access,
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(body),
        },
      }, (r) => {
        let d = ''; r.on('data', c => d += c);
        r.on('end', () => resolve({ status: r.statusCode, body: d }));
      });
      req.on('error', reject);
      req.write(body);
      req.end();
    });
    console.log('[fcm] push ->', res.status, res.body.slice(0, 200));
    return res.status === 200;
  } catch (e) {
    console.log('[fcm] push failed:', e.message);
    return false;
  }
}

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

// canonical id -> { ws, id (canonical), displayId (as typed), name, lastBeat }
const users = new Map();

// Heartbeat timeout (v4): a phone whose app was killed or uninstalled
// never sends a close frame, so its socket can sit half-open on the
// server forever and block the owner from logging in again. The app
// sends a heartbeat every 30s; any socket silent for > 90s is dropped.
const HEARTBEAT_TIMEOUT_MS = 90000;
const _hbTimer = setInterval(() => {
  const now = Date.now();
  for (const u of [...users.values()]) {
    if (now - (u.lastBeat || 0) > HEARTBEAT_TIMEOUT_MS) {
      console.log(`[heartbeat-timeout] dropping silent socket for ${u.name} (${u.id})`);
      try { u.ws.close(4001, 'heartbeat timeout'); } catch (e) {}
    }
  }
}, 30000);
if (_hbTimer.unref) _hbTimer.unref();

// Last-seen timestamps for EVERY known user (online or not):
// canonical id -> { name, lastSeen (epoch ms) }. Updated on register,
// on any message, on heartbeat, and on disconnect.
const lastSeen = new Map();

// FCM device tokens for waking locked phones:
// canonical id -> token string. Re-registered by the app on each launch.
const deviceTokens = new Map();

// Pending call invites for users who are offline when the call is placed.
// Delivered when they register again — this is what lets a call accepted
// on the lock screen (native UI) reach the web client after it restarts.
const pendingInvites = new Map(); // canonical targetId -> [msg, ...]

// Pending TEXT messages for offline users — same pattern as invites:
// stored (last 50 per target) and delivered on register.
const pendingMessages = new Map(); // canonical targetId -> [msg, ...]

// Reload tokens + queues saved by a previous process (v1.2.11).
loadState();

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

// Take all pending items queued under ANY spelling of this number
// (v1.2.5): a caller may dial a short spelling ('95272966') while the
// phone registered as '96895272966' — the queue key is the dialed
// spelling, so an exact-only lookup on register silently dropped the
// queued invite/message and the call never arrived. Suffix-match the
// keys the same way findUser/findToken do.
function takePending(map, id) {
  const out = [];
  for (const [key, list] of [...map.entries()]) {
    if (phonesMatch(key, id)) { out.push(...list); map.delete(key); }
  }
  return out;
}

// FCM token by ANY spelling of the number (same suffix rule as
// findUser): the token is stored under the canonical id from register,
// but the caller may dial a shorter spelling — an exact-only lookup
// missed the push and the locked phone never rang (v1.2.5).
function findToken(raw) {
  const canon = normalizePhone(raw);
  if (!canon) return null;
  if (deviceTokens.has(canon)) return deviceTokens.get(canon);
  const cands = [...deviceTokens.entries()].filter(([k]) => phonesMatch(k, canon));
  return cands.length === 1 ? cands[0][1] : null;
}

// ---- zombie-socket detection (v1.2.11) ----
// A locked phone's WebView pauses: JS timers stop, heartbeats stop —
// but the TCP socket stays open, so the server kept listing the phone
// online and forwarding call-invites / chat live into a paused WebView,
// where they were lost forever (no ack, no queue, no FCM). A user is
// only reachable if the socket is open AND it has spoken recently.
// Heartbeats come every 30s, so 45s leaves margin for jitter; a call
// placed within ~15s of the phone locking can still slip through live
// (documented residual window — the client's 45s no-answer timer then
// ends it cleanly with "لم يرد" instead of ringing forever).
// ZOMBIE_SILENCE_MS is env-overridable so the tests can use a short
// window (ZOMBIE_SILENCE_MS=3000) instead of waiting 45s.
const ZOMBIE_SILENCE_MS = Number(process.env.ZOMBIE_SILENCE_MS || 45000);
function isReachable(u) {
  return !!u && (Date.now() - (u.lastBeat || 0) <= ZOMBIE_SILENCE_MS);
}
// Presence list: only reachable users show as online — a zombie must
// never be displayed as "متصل الآن" while nothing can reach it.
function visibleUsers() {
  return [...users.values()]
    .filter(isReachable)
    .map(u => ({ id: u.id, name: u.name, lastSeen: lastSeen.get(u.id)?.lastSeen || Date.now() }));
}

function broadcastUsers() {
  const list = visibleUsers();
  for (const u of users.values()) send(u.ws, { type: 'users', users: list });
}

wss.on('connection', (ws) => {
  let myId = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return send(ws, { type: 'error', message: 'Bad JSON' }); }

    // Any message from a registered user refreshes their last-seen time
    // and proves the socket is alive (heartbeat timeout, v4).
    if (myId && lastSeen.has(myId)) lastSeen.get(myId).lastSeen = Date.now();
    if (myId && users.has(myId)) users.get(myId).lastBeat = Date.now();

    switch (msg.type) {
      case 'heartbeat':
        // Keep-alive from the app (every ~30s): refreshes last-seen and
        // proves the socket is still alive. No reply needed.
        break;
      case 'register-token': {
        // The app's Firebase device token — used to wake this phone for
        // an incoming call when it is offline / the app is not open.
        const token = String(msg.token || '').trim();
        if (myId && token) {
          deviceTokens.set(myId, token);
          saveState(); // v1.2.11: survive restarts/deploys
          console.log(`[fcm] token registered for ${myId}`);
        }
        break;
      }
      case 'register': {
        // id: phone number in ANY format; stored canonical so every
        // spelling of the same number reaches the same user.
        const id = normalizePhone(msg.id);
        const name = String(msg.name || '').trim() || id;
        if (!id) return send(ws, { type: 'error', message: 'register needs an id' });
        // LAST LOGIN WINS (v4): if this id is already online on another
        // socket (stale session — app killed/uninstalled without a close
        // frame, or the same number on the other phone), the old session
        // is told first, then disconnected. A user must NEVER be locked
        // out of his own number by a dead session.
        // Same number, different spelling (95272966 vs +96895272966):
        // take over the UNIQUE suffix match too, so two spellings of
        // one number can never both sit online and make lookups
        // ambiguous (findUser treats ambiguous suffix matches as "not
        // found", which would break calls to that number).
        let prev = users.get(id);
        if (!prev) {
          const cands = [...users.values()].filter(u => u.ws !== ws && phonesMatch(u.id, id));
          if (cands.length === 1) prev = cands[0];
        }
        if (prev && prev.ws !== ws) {
          console.log(`[register] ${name} (${id}) takes over from previous session (${prev.id})`);
          try { send(prev.ws, { type: 'logged-in-elsewhere' }); } catch (e) {}
          if (prev.id !== id) users.delete(prev.id); // drop the stale spelling now; its close handler finds nothing left to clean
          try { prev.ws.close(4000, 'logged in elsewhere'); } catch (e) {}
        }
        myId = id;
        users.set(id, { ws, id, name, lastBeat: Date.now() });
        lastSeen.set(id, { name, lastSeen: Date.now() });
        console.log(`[register] ${name} (${id})`);
        send(ws, { type: 'registered', id, name, online: visibleUsers() });
        // Deliver any call invites that arrived while this user was offline.
        // v1.2.5: takePending matches ANY spelling of the number, so an
        // invite dialed as '95272966' still reaches a phone registered
        // as '96895272966'.
        const queued = takePending(pendingInvites, id);
        queued.forEach(m => send(ws, m));
        if (queued.length) console.log(`[register] delivered ${queued.length} queued invite(s) to ${id}`);
        // Deliver any text messages that arrived while this user was offline.
        const queuedMsgs = takePending(pendingMessages, id);
        queuedMsgs.forEach(m => send(ws, m));
        if (queuedMsgs.length) console.log(`[register] delivered ${queuedMsgs.length} queued message(s) to ${id}`);
        if (queued.length || queuedMsgs.length) saveState(); // v1.2.11: queues changed
        broadcastUsers();
        for (const u of users.values()) if (u.id !== id) send(u.ws, { type: 'user-joined', user: { id, name } });
        break;
      }
      case 'list-users':
        send(ws, { type: 'users', users: visibleUsers() });
        break;
      case 'lookup-user': {
        // Add-contact by phone number alone: return the registered name.
        // Online users first; if offline, fall back to the last-seen
        // record (they registered before, so their name is known even
        // while their phone is off).
        const q = normalizePhone(msg.phone);
        const u = findUser(msg.phone);
        let name, id, online = false, seen;
        if (u) {
          id = u.id; name = u.name; online = true;
          seen = lastSeen.get(u.id);
        } else {
          const cands = [...lastSeen.entries()].filter(([k]) => phonesMatch(k, q));
          if (cands.length === 1) {
            [id, seen] = cands[0];
            name = seen.name;
          }
        }
        send(ws, {
          type: 'lookup-result',
          phone: q,
          found: !!name,
          id,
          name,
          online,
          lastSeen: seen ? seen.lastSeen : undefined,
        });
        break;
      }
      case 'call-invite': {
        // Queue the invite if the target is offline — delivered on register.
        // Also wake the target's phone with an FCM push if we have its
        // device token (phone locked / app not open). Tell the caller
        // whether a push went out (fcmSent), so the caller can keep
        // ringing instead of giving up with "offline" (v1.2.5).
        // v1.2.11 — ZOMBIE: an open socket that has been silent > 45s is
        // a locked phone whose WebView is paused; a live send into it
        // would be lost forever, so treat it exactly like offline
        // (queue + FCM) instead of forwarding live.
        const target = findUser(msg.to);
        if (!isReachable(target)) {
          const key = normalizePhone(msg.to);
          const list = pendingInvites.get(key) || [];
          list.push({ ...msg, from: myId || msg.from });
          pendingInvites.set(key, list.slice(-5)); // keep last 5
          saveState();
          const token = findToken(msg.to); // suffix-aware (v1.2.5)
          if (token) {
            sendFcmPush(token, {
              type: 'call-invite', callId: msg.callId, kind: msg.kind || 'video',
              caller: myId || msg.from, callerName: msg.fromName || myId || '',
            }).then(sent => send(ws, { type: 'invite-queued', callId: msg.callId, to: msg.to, fcmSent: !!sent }));
          } else {
            console.log(`[fcm] no token for ${msg.to} — call push skipped`);
            send(ws, { type: 'invite-queued', callId: msg.callId, to: msg.to, fcmSent: false });
          }
          break;
        }
        send(target.ws, { ...msg, from: myId || msg.from });
        break;
      }
      case 'chat-message': {
        // Text message between family contacts (Messenger-style chat box).
        // Live when the target is online; stored + delivered on register
        // when offline (same pattern as call invites).
        const text = String(msg.text || '').trim().slice(0, 2000);
        if (!text) return send(ws, { type: 'error', message: 'Empty message' });
        const out = {
          type: 'chat-message',
          from: myId || msg.from,
          fromName: msg.fromName || myId || '',
          text,
          msgId: msg.msgId || ('m' + Date.now().toString(36) + Math.random().toString(36).slice(2, 6)),
          ts: msg.ts || Date.now(),
        };
        const target = findUser(msg.to);
        // v1.2.11 — ZOMBIE + CHAT WAKE: a silent > 45s socket is a locked
        // phone; a live send into it would be lost. Queue it AND wake
        // the phone with a data-only chat push (the Android service
        // posts a normal notification for it) — chat used to have no
        // wake path at all, so a message to a locked phone could never
        // arrive until the phone was unlocked and the app reopened.
        if (!isReachable(target)) {
          const key = normalizePhone(msg.to);
          const list = pendingMessages.get(key) || [];
          list.push(out);
          pendingMessages.set(key, list.slice(-50)); // keep last 50
          saveState();
          const token = findToken(msg.to);
          if (token) {
            sendFcmPush(token, {
              type: 'chat-message', from: out.from, fromName: out.fromName,
              text: out.text, msgId: out.msgId,
            }).catch(() => {});
          } else {
            console.log(`[fcm] no token for ${msg.to} — chat push skipped`);
          }
          return send(ws, { type: 'chat-queued', msgId: out.msgId, to: msg.to });
        }
        send(target.ws, out);
        send(ws, { type: 'chat-sent', msgId: out.msgId, to: msg.to });
        break;
      }
      case 'call-accept':
      case 'call-decline':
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
      case 'call-end': {
        // The caller gave up (e.g. no answer within the ring timeout):
        // drop any queued invite for this callId, so a call that no
        // longer exists can never ring — or connect — later ("the line
        // opened by itself", v1.2.5). Then forward to the target if
        // online; if offline there is nothing to clean up.
        for (const [key, list] of pendingInvites) {
          const kept = list.filter(m => m.callId !== msg.callId);
          if (kept.length) pendingInvites.set(key, kept);
          else pendingInvites.delete(key);
        }
        saveState(); // v1.2.11: queue changed
        const target = findUser(msg.to);
        if (!target) break; // offline already — nothing to tell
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
      // Last-seen = the moment they disconnected (kept in the map so
      // the contacts list can still show "آخر ظهور …").
      if (lastSeen.has(myId)) lastSeen.get(myId).lastSeen = Date.now();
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
