/**
 * You & Me - Talk — real-time backend server
 * ------------------------------------------------------------
 * Stack: Node.js 22+, Express + Socket.io only.
 * No paid database, no external services.
 *
 * Persistence: in-memory state + JSON files under ./data/
 *   - data/users.json  — registered accounts (bcrypt password hashes)
 *   - data/chats.json  — finished-chat records + user reports
 * Files are saved on every change, so a restart keeps accounts.
 * NOTE: Railway's filesystem is ephemeral — data/*.json will not
 * survive a redeploy there. Add a real database before relying
 * on Railway persistence in production.
 *
 * Auth: POST /api/register and /api/login return a simple opaque
 * token (crypto.randomBytes). Socket.io clients send it as
 *   io(url, { auth: { token } })
 * Tokens live in memory only — users must log in again after a
 * server restart.
 *
 * Compatibility: the server also speaks the web client's protocol
 * (see webapp-with-server.html): `message` / `read` / `call-response` /
 * `call-incoming` / `partner-next` / `queue-status` aliases, plus REST
 * GET /api/me, POST /api/guest, GET /api/online, GET /api/rooms.
 * /api/nearby, /api/online and /api/rooms return BARE ARRAYS to match
 * the client; /api/register and /api/login return {ok, token, user}.
 *
 * Safety: message rate limit (~20/min per socket), 2000-char max,
 * ~2 MB cap on photo/voice data URLs, block list enforced at
 * match time, reports stored in data/chats.json.
 */
'use strict';

const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const express = require('express');
const cors = require('cors');
const bcrypt = require('bcryptjs');
const http = require('http');
const { Server } = require('socket.io');

// ---------------------------------------------------------------- config
const PORT = Number(process.env.PORT || 3000);
// Dev-only placeholder secret. NOT a real user credential.
// Set TOKEN_SECRET in production; it is only used to namespace tokens.
const TOKEN_SECRET = process.env.TOKEN_SECRET || 'dev-secret-change-in-production';

const DATA_DIR = path.join(__dirname, 'data');
const USERS_FILE = path.join(DATA_DIR, 'users.json');
const CHATS_FILE = path.join(DATA_DIR, 'chats.json');

const MAX_MESSAGE_LENGTH = 2000;          // chars
const MAX_DATA_URL_BYTES = 2 * 1024 * 1024; // ~2 MB (photo / voice payload)
const MESSAGE_RATE_LIMIT = 20;            // messages per window
const RATE_WINDOW_MS = 60 * 1000;         // 1 minute

// ---------------------------------------------------------------- persistence
fs.mkdirSync(DATA_DIR, { recursive: true });

function loadJson(file, fallback) {
  try {
    return JSON.parse(fs.readFileSync(file, 'utf8'));
  } catch {
    return fallback;
  }
}

let users = loadJson(USERS_FILE, []);            // array of user records
let chatStore = loadJson(CHATS_FILE, { chats: [], reports: [] });
if (!Array.isArray(chatStore.chats)) chatStore.chats = [];
if (!Array.isArray(chatStore.reports)) chatStore.reports = [];

function saveUsers() {
  fs.writeFileSync(USERS_FILE, JSON.stringify(users, null, 2));
}
function saveChats() {
  fs.writeFileSync(CHATS_FILE, JSON.stringify(chatStore, null, 2));
}

// Public view of a user — never includes the password hash.
function publicUser(u) {
  if (!u) return null;
  return {
    id: u.id,
    name: u.name,
    age: u.age,
    gender: u.gender,
    country: u.country,
    language: u.language,
    interests: u.interests || [],
  };
}
function findUserById(id) { return users.find((u) => u.id === id); }
function findUserByEmail(email) {
  return users.find((u) => u.email === String(email || '').trim().toLowerCase());
}

// ---------------------------------------------------------------- in-memory state
// token -> userId (in-memory only; re-login is required after a restart)
const tokens = new Map();
// userId -> socket (online users)
const onlineSockets = new Map();
// roomId -> { id, users: [userId, userId], createdAt, messageCount }
const rooms = new Map();
// socketId -> { userId, socket } waiting to be matched
const queue = [];
// socketId -> last join-queue prefs, so `next` can re-queue the requester
const lastQueuePrefs = new Map();
// socketId -> timestamps of recent messages (rate limiting)
const messageTimestamps = new Map();

function onlineCount() { return onlineSockets.size; }
function queuedCount() { return queue.length; }

function isBlocked(aId, bId) {
  const a = findUserById(aId);
  const b = findUserById(bId);
  if (!a || !b) return true;
  return (a.blocked || []).includes(bId) || (b.blocked || []).includes(aId);
}

function removeFromQueue(socketId) {
  const i = queue.findIndex((q) => q.socketId === socketId);
  if (i !== -1) queue.splice(i, 1);
}

// ---------------------------------------------------------------- nearby distances
// Approximate distances between countries (km, capital to capital,
// rounded). Same country = "Near". Same region without an exact pair
// falls back to a rough regional figure. NEVER exact GPS — these are
// coarse, public, country-level approximations only.
const COUNTRY_REGION = {
  Pakistan: 'South Asia', India: 'South Asia', Bangladesh: 'South Asia',
  Nepal: 'South Asia', 'Sri Lanka': 'South Asia', Afghanistan: 'South Asia',
  'United Arab Emirates': 'Middle East', 'Saudi Arabia': 'Middle East',
  Qatar: 'Middle East', Turkey: 'Middle East', Egypt: 'Middle East',
  'United Kingdom': 'Europe', Germany: 'Europe', France: 'Europe',
  Spain: 'Europe', Italy: 'Europe', Netherlands: 'Europe',
  'United States': 'North America', Canada: 'North America', Mexico: 'North America',
  Brazil: 'South America', Argentina: 'South America',
  Nigeria: 'Africa', Kenya: 'Africa', 'South Africa': 'Africa',
  Australia: 'Oceania', 'New Zealand': 'Oceania',
  China: 'East Asia', Japan: 'East Asia', 'South Korea': 'East Asia',
  Indonesia: 'Southeast Asia', Malaysia: 'Southeast Asia',
  Philippines: 'Southeast Asia', Thailand: 'Southeast Asia', Vietnam: 'Southeast Asia',
};
const REGION_FALLBACK_KM = {
  'South Asia': 1500, 'Middle East': 2000, Europe: 1500,
  'North America': 3000, 'South America': 3000, Africa: 4000,
  Oceania: 3000, 'East Asia': 2500, 'Southeast Asia': 2000,
};
// Pair key is the two country names sorted and joined with "|".
const COUNTRY_DISTANCE_KM = {
  'India|Pakistan': 1400, 'Bangladesh|Pakistan': 2200, 'Nepal|Pakistan': 1400,
  'Pakistan|Sri Lanka': 2800, 'Afghanistan|Pakistan': 800,
  'Pakistan|United Arab Emirates': 2000, 'Pakistan|Saudi Arabia': 3000,
  'India|United Arab Emirates': 2200, 'India|Saudi Arabia': 3200,
  'India|Nepal': 900, 'Bangladesh|India': 1400,
  'Saudi Arabia|United Arab Emirates': 1000,
  'United Kingdom|United States': 5500, 'Canada|United States': 2000,
  'France|United Kingdom': 500, 'Germany|United Kingdom': 900,
  'France|Germany': 800, 'Italy|Spain': 1300,
  'Australia|New Zealand': 4100, 'China|Japan': 2100,
  'China|Pakistan': 3200, 'Indonesia|Malaysia': 1500,
};

function distanceLabel(fromCountry, toCountry) {
  if (!fromCountry || !toCountry) return 'Unknown';
  if (fromCountry === toCountry) return 'Near';
  const key = [fromCountry, toCountry].sort().join('|');
  if (COUNTRY_DISTANCE_KM[key]) return `~${COUNTRY_DISTANCE_KM[key].toLocaleString()} km approx`;
  const r1 = COUNTRY_REGION[fromCountry];
  const r2 = COUNTRY_REGION[toCountry];
  if (r1 && r1 === r2) return `~${(REGION_FALLBACK_KM[r1] || 2000).toLocaleString()} km approx`;
  return 'Far';
}

// ---------------------------------------------------------------- HTTP app
const app = express();
app.use(cors()); // Open CORS for now — restrict origins in production.
app.use(express.json({ limit: '3mb' }));

app.get('/', (req, res) => {
  res.type('html').send(`<!doctype html><html><head><meta charset="utf-8">
<title>You &amp; Me - Talk — server</title></head><body style="font-family:sans-serif;max-width:640px;margin:40px auto">
<h1>You &amp; Me - Talk</h1><p>Real-time chat server is running.</p>
<ul><li>Online now: <strong>${onlineCount()}</strong></li>
<li>In matching queue: <strong>${queuedCount()}</strong></li>
<li>Registered users: <strong>${users.length}</strong></li>
<li>Active rooms: <strong>${rooms.size}</strong></li></ul>
<p>Health check: <a href="/health">/health</a> &nbsp;·&nbsp; Stats: <a href="/api/stats">/api/stats</a></p>
</body></html>`);
});

app.get('/health', (req, res) => {
  res.json({ ok: true, online: onlineCount(), queued: queuedCount() });
});

app.get('/api/stats', (req, res) => {
  res.json({
    ok: true,
    users: users.length,
    online: onlineCount(),
    queued: queuedCount(),
    rooms: rooms.size,
    chats: chatStore.chats.length,
    reports: chatStore.reports.length,
  });
});

// --- register ---------------------------------------------------------------
app.post('/api/register', async (req, res) => {
  const { name, email, password, age, gender, country, language, interests } = req.body || {};
  if (!name || !email || !password) {
    return res.status(400).json({ ok: false, error: 'name, email and password are required' });
  }
  if (String(password).length < 6) {
    return res.status(400).json({ ok: false, error: 'password must be at least 6 characters' });
  }
  if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(String(email))) {
    return res.status(400).json({ ok: false, error: 'invalid email' });
  }
  if (age !== undefined && (Number(age) < 18 || Number(age) > 120)) {
    return res.status(400).json({ ok: false, error: 'age must be 18 or older' });
  }
  if (findUserByEmail(email)) {
    return res.status(409).json({ ok: false, error: 'email already registered' });
  }
  const passwordHash = await bcrypt.hash(String(password), 10);
  const user = {
    id: crypto.randomUUID(),
    name: String(name).trim(),
    email: String(email).trim().toLowerCase(),
    passwordHash,
    age: age === undefined ? null : Number(age),
    gender: gender || null,
    country: country || null,
    language: language || null,
    interests: Array.isArray(interests) ? interests.map(String) : [],
    blocked: [],
    createdAt: new Date().toISOString(),
  };
  users.push(user);
  saveUsers();
  const token = makeToken(user.id);
  res.status(201).json({ ok: true, token, user: publicUser(user) });
});

// --- login ------------------------------------------------------------------
app.post('/api/login', async (req, res) => {
  const { email, password } = req.body || {};
  if (!email || !password) {
    return res.status(400).json({ ok: false, error: 'email and password are required' });
  }
  const user = findUserByEmail(email);
  if (!user || !(await bcrypt.compare(String(password), user.passwordHash))) {
    return res.status(401).json({ ok: false, error: 'invalid email or password' });
  }
  const token = makeToken(user.id);
  res.json({ ok: true, token, user: publicUser(user) });
});

// --- nearby (online users, approximate distance only) -----------------------
// Returns a BARE ARRAY (client protocol): [{...publicUser, distance, distanceText}]
app.get('/api/nearby', (req, res) => {
  const country = req.query.country ? String(req.query.country) : null;
  const list = [...onlineSockets.keys()]
    .map((id) => findUserById(id))
    .filter(Boolean)
    .map((u) => {
      const distance = distanceLabel(country, u.country);
      return { ...publicUser(u), distance, distanceText: distance };
    });
  res.json(list);
});

// --- auth helper (Bearer token) ----------------------------------------------
function authUser(req) {
  const h = req.headers.authorization || '';
  const token = h.startsWith('Bearer ') ? h.slice(7) : null;
  const userId = token ? verifyToken(token) : null;
  return userId ? findUserById(userId) : null;
}

// --- me ----------------------------------------------------------------------
app.get('/api/me', (req, res) => {
  const user = authUser(req);
  if (!user) return res.status(401).json({ error: 'unauthorized' });
  res.json({ user: publicUser(user) });
});

// --- guest login (no password) ------------------------------------------------
app.post('/api/guest', async (req, res) => {
  const n = crypto.randomBytes(3).toString('hex');
  const user = {
    id: crypto.randomUUID(),
    name: `Guest ${n.slice(0, 4).toUpperCase()}`,
    email: `guest-${n}@guest.local`,
    passwordHash: await bcrypt.hash(crypto.randomBytes(16).toString('hex'), 10),
    age: null, gender: null, country: null, language: null,
    interests: [], blocked: [], guest: true,
    createdAt: new Date().toISOString(),
  };
  users.push(user);
  saveUsers();
  const token = makeToken(user.id);
  res.json({ token, user: publicUser(user) });
});

// --- online users (bare array, client protocol) -------------------------------
app.get('/api/online', (req, res) => {
  const list = [...onlineSockets.keys()]
    .map((id) => findUserById(id))
    .filter(Boolean)
    .map((u) => ({ ...publicUser(u), online: true }));
  res.json(list);
});

// --- my rooms (bare array, client protocol) ------------------------------------
app.get('/api/rooms', (req, res) => {
  const user = authUser(req);
  if (!user) return res.status(401).json({ error: 'unauthorized' });
  const list = [...rooms.values()]
    .filter((r) => r.users.includes(user.id))
    .map((r) => {
      const partnerId = r.users.find((id) => id !== user.id);
      return {
        roomId: r.id,
        partner: publicUser(findUserById(partnerId)),
        lastMessage: null,
        unread: 0,
        updatedAt: r.createdAt,
      };
    });
  res.json(list);
});

// --- report -----------------------------------------------------------------
// Accepts {reporterId, targetId, reason} and the client shape
// {userId (=target), reason} with a Bearer token identifying the reporter.
app.post('/api/report', (req, res) => {
  const { reporterId, targetId, reason } = req.body || {};
  const authed = authUser(req);
  const repId = reporterId || (authed && authed.id);
  const tgtId = targetId || req.body.userId;
  if (!repId || !tgtId || !reason) {
    return res.status(400).json({ ok: false, error: 'reporterId, targetId and reason are required' });
  }
  if (!findUserById(repId) || !findUserById(tgtId)) {
    return res.status(404).json({ ok: false, error: 'user not found' });
  }
  chatStore.reports.push({
    id: crypto.randomUUID(),
    reporterId: repId, targetId: tgtId, reason: String(reason),
    createdAt: new Date().toISOString(),
  });
  saveChats();
  res.json({ ok: true, message: 'report stored' });
});

// --- block ------------------------------------------------------------------
// Accepts {userId, targetId} and the client shape {userId (=target)}
// with a Bearer token identifying the blocker.
app.post('/api/block', (req, res) => {
  const { userId, targetId } = req.body || {};
  const authed = authUser(req);
  const blockerId = userId && targetId ? userId : (authed && authed.id);
  const tgtId = targetId || userId;
  if (!blockerId || !tgtId) {
    return res.status(400).json({ ok: false, error: 'userId and targetId are required' });
  }
  const user = findUserById(blockerId);
  if (!user || !findUserById(tgtId)) {
    return res.status(404).json({ ok: false, error: 'user not found' });
  }
  if (blockerId === tgtId) {
    return res.status(400).json({ ok: false, error: 'cannot block yourself' });
  }
  user.blocked = user.blocked || [];
  if (!user.blocked.includes(tgtId)) user.blocked.push(tgtId);
  saveUsers();
  // If they are currently chatting, end that room immediately.
  for (const [roomId, room] of rooms) {
    if (room.users.includes(blockerId) && room.users.includes(tgtId)) {
      endRoom(roomId, 'blocked');
    }
  }
  removeFromQueueForUser(tgtId);
  res.json({ ok: true, message: 'user blocked', blocked: user.blocked });
});

function removeFromQueueForUser(userId) {
  const entry = queue.find((q) => q.userId === userId);
  if (entry) removeFromQueue(entry.socketId);
}

// Token: "userId.random" namespaced with the server secret so a token
// minted by one deployment is not valid on another with a different secret.
function makeToken(userId) {
  const random = crypto.randomBytes(24).toString('hex');
  const tag = crypto.createHmac('sha256', TOKEN_SECRET).update(`${userId}.${random}`).digest('hex').slice(0, 16);
  const token = `${userId}.${random}.${tag}`;
  tokens.set(token, userId);
  return token;
}
function verifyToken(token) {
  if (!token || typeof token !== 'string') return null;
  return tokens.get(token) || null; // only tokens minted by this process
}

// ---------------------------------------------------------------- Socket.io
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*', methods: ['GET', 'POST'] } });

// Auth: token from handshake auth (or query string as a fallback).
io.use((socket, next) => {
  const token = socket.handshake.auth?.token || socket.handshake.query?.token;
  const userId = verifyToken(token);
  if (!userId) return next(new Error('unauthorized: invalid or missing token'));
  const user = findUserById(userId);
  if (!user) return next(new Error('unauthorized: user not found'));
  socket.userId = userId;
  socket.user = user;
  next();
});

function tryMatch(waiting) {
  // Score waiting users: same country +3, same language +2, +1 per
  // shared interest. Best score wins; ties go to whoever waited longest.
  // Anyone left unmatched stays queued. Blocked pairs are never matched.
  let best = null;
  let bestScore = -1;
  for (const candidate of queue) {
    if (candidate.socketId === waiting.socketId) continue;
    if (isBlocked(waiting.userId, candidate.userId)) continue;
    let score = 0;
    if (waiting.country && waiting.country === candidate.country) score += 3;
    if (waiting.language && waiting.language === candidate.language) score += 2;
    const shared = (waiting.interests || []).filter((i) => (candidate.interests || []).includes(i));
    score += shared.length;
    if (score > bestScore) { bestScore = score; best = candidate; }
  }
  // Fallback: if nobody scored, match with any non-blocked waiting user.
  if (!best) {
    best = queue.find((c) => c.socketId !== waiting.socketId && !isBlocked(waiting.userId, c.userId)) || null;
  }
  if (!best) return null;

  removeFromQueue(waiting.socketId);
  removeFromQueue(best.socketId);
  const roomId = crypto.randomUUID();
  const room = { id: roomId, users: [waiting.userId, best.userId], createdAt: new Date().toISOString(), messageCount: 0 };
  rooms.set(roomId, room);

  const sockA = io.sockets.sockets.get(waiting.socketId);
  const sockB = io.sockets.sockets.get(best.socketId);
  if (!sockA || !sockB) { // partner disconnected mid-match
    rooms.delete(roomId);
    return null;
  }
  sockA.join(roomId);
  sockB.join(roomId);
  sockA.emit('matched', { roomId, partner: publicUser(findUserById(best.userId)) });
  sockB.emit('matched', { roomId, partner: publicUser(findUserById(waiting.userId)) });
  return room;
}

function endRoom(roomId, reason = 'ended') {
  const room = rooms.get(roomId);
  if (!room) return null;
  rooms.delete(roomId);
  for (const userId of room.users) {
    const sock = onlineSockets.get(userId);
    if (sock) sock.leave(roomId);
  }
  chatStore.chats.push({
    roomId, users: room.users, messageCount: room.messageCount,
    startedAt: room.createdAt, endedAt: new Date().toISOString(), reason,
  });
  saveChats();
  return room;
}

function checkRateLimit(socket) {
  const now = Date.now();
  const stamps = (messageTimestamps.get(socket.id) || []).filter((t) => now - t < RATE_WINDOW_MS);
  if (stamps.length >= MESSAGE_RATE_LIMIT) return false;
  stamps.push(now);
  messageTimestamps.set(socket.id, stamps);
  return true;
}

io.on('connection', (socket) => {
  const userId = socket.userId;
  onlineSockets.set(userId, socket);
  console.log(`[connect] ${socket.user.name} (${userId}) online=${onlineCount()}`);

  // --- join the random-matching queue -------------------------------------
  socket.on('join-queue', (prefs = {}) => {
    const entry = {
      socketId: socket.id,
      userId,
      country: prefs.country || socket.user.country || null,
      language: prefs.language || socket.user.language || null,
      interests: Array.isArray(prefs.interests) ? prefs.interests : (socket.user.interests || []),
    };
    removeFromQueue(socket.id);
    queue.push(entry);
    lastQueuePrefs.set(socket.id, entry);
    const pos = queue.findIndex((q) => q.socketId === socket.id) + 1;
    socket.emit('queued', { queued: queue.length });
    socket.emit('queue-status', { position: pos, online: onlineCount() });
    tryMatch(entry);
  });

  // --- leave the queue (client protocol) --------------------------------------
  socket.on('leave-queue', () => {
    removeFromQueue(socket.id);
    socket.emit('queued', { queued: queue.length });
    socket.emit('queue-status', { position: 0, online: onlineCount() });
  });

  // --- chat message (relayed to partner only) ------------------------------
  // Accepts BOTH shapes: server protocol `chat-message` {text, dataUrl}
  // and client protocol `message` {content, clientId}. Emits to the partner
  // BOTH `chat-message` and `message`, and echoes `message` back to the
  // sender (client matches it via clientId to upgrade ✓ → ✓✓).
  function handleSendMessage(msg = {}) {
    const { roomId, type = 'text' } = msg;
    // Client shape uses `content`; server shape uses `text` / `dataUrl`.
    const text = msg.text !== undefined ? msg.text : (type === 'text' ? msg.content : undefined);
    const dataUrl = msg.dataUrl !== undefined ? msg.dataUrl : (type !== 'text' ? msg.content : undefined);
    const { duration, clientId } = msg;
    const room = rooms.get(roomId);
    if (!room || !room.users.includes(userId)) {
      socket.emit('error', { error: 'not in this room' });
      return null;
    }
    if (!['text', 'photo', 'voice'].includes(type)) {
      socket.emit('error', { error: 'invalid message type' });
      return null;
    }
    if (type === 'text' && (!text || !String(text).trim())) {
      socket.emit('error', { error: 'empty message' });
      return null;
    }
    if (text && String(text).length > MAX_MESSAGE_LENGTH) {
      socket.emit('error', { error: `message too long (max ${MAX_MESSAGE_LENGTH} chars)` });
      return null;
    }
    if (dataUrl) {
      const approxBytes = Math.ceil(String(dataUrl).length * 0.75);
      if (approxBytes > MAX_DATA_URL_BYTES) {
        socket.emit('error', { error: 'attachment too large (max ~2 MB)' });
        return null;
      }
    }
    if (!checkRateLimit(socket)) {
      socket.emit('error', { error: 'rate limit: max 20 messages per minute' });
      return null;
    }
    room.messageCount += 1;
    const out = {
      messageId: crypto.randomUUID(),
      roomId,
      from: userId,
      type,
      text: text ? String(text) : undefined,
      dataUrl: dataUrl || undefined,
      duration: duration || undefined,
      createdAt: new Date().toISOString(),
    };
    const clientShape = {
      id: out.messageId, roomId, senderId: userId, type,
      content: type === 'text' ? out.text : out.dataUrl,
      ts: out.createdAt, clientId: clientId || undefined,
    };
    socket.to(roomId).emit('chat-message', out);
    socket.to(roomId).emit('message', clientShape);
    socket.emit('message-sent', { messageId: out.messageId, roomId });
    socket.emit('message', clientShape); // sender echo for tick upgrade
    return out;
  }
  socket.on('chat-message', handleSendMessage);
  socket.on('message', handleSendMessage);

  // --- typing indicator -----------------------------------------------------
  socket.on('typing', ({ roomId, typing } = {}) => {
    const room = rooms.get(roomId);
    if (!room || !room.users.includes(userId)) return;
    socket.to(roomId).emit('typing', { roomId, userId, typing: !!typing });
  });

  // --- read receipt -----------------------------------------------------------
  function handleRead({ roomId, messageId } = {}) {
    const room = rooms.get(roomId);
    if (!room || !room.users.includes(userId)) return;
    socket.to(roomId).emit('message-read', { roomId, messageId, userId });
  }
  socket.on('message-read', handleRead);
  socket.on('read', handleRead); // client protocol alias

  // --- cards / block / report over socket (client protocol) ------------------
  socket.on('card-like', () => { /* like is UI-local in the client; no server state needed */ });
  socket.on('card-pass', () => { /* pass is UI-local in the client; no server state needed */ });
  socket.on('block-user', ({ userId: targetId } = {}) => {
    if (!targetId || targetId === userId) return;
    const user = findUserById(userId);
    if (!user) return;
    user.blocked = user.blocked || [];
    if (!user.blocked.includes(targetId)) user.blocked.push(targetId);
    saveUsers();
    for (const [roomId, room] of rooms) {
      if (room.users.includes(userId) && room.users.includes(targetId)) endRoom(roomId, 'blocked');
    }
    removeFromQueueForUser(targetId);
  });
  socket.on('report-user', ({ userId: targetId, reason } = {}) => {
    if (!targetId || !reason) return;
    chatStore.reports.push({
      id: crypto.randomUUID(),
      reporterId: userId, targetId, reason: String(reason),
      createdAt: new Date().toISOString(),
    });
    saveChats();
  });

  // --- next: end this room and re-queue the requester -----------------------
  socket.on('next', ({ roomId } = {}) => {
    const room = endRoom(roomId, 'next');
    if (!room) return socket.emit('error', { error: 'room not found' });
    const partnerId = room.users.find((id) => id !== userId);
    const partnerSock = partnerId && onlineSockets.get(partnerId);
    if (partnerSock) {
      partnerSock.emit('chat-ended', { roomId, reason: 'next' });
      partnerSock.emit('partner-next', { roomId }); // client protocol
    }
    socket.emit('chat-ended', { roomId, reason: 'next' });
    // Re-queue the requester with their last preferences.
    const prefs = lastQueuePrefs.get(socket.id);
    if (prefs) {
      const entry = { ...prefs, socketId: socket.id };
      removeFromQueue(socket.id);
      queue.push(entry);
      socket.emit('queued', { queued: queue.length });
      socket.emit('queue-status', { position: queue.length, online: onlineCount() });
      tryMatch(entry);
    }
  });

  // --- end-chat: end the room for both ---------------------------------------
  socket.on('end-chat', ({ roomId } = {}) => {
    const room = endRoom(roomId, 'ended');
    if (!room) return socket.emit('error', { error: 'room not found' });
    socket.to(roomId).emit('chat-ended', { roomId, reason: 'ended' });
    socket.emit('chat-ended', { roomId, reason: 'ended' });
  });

  // --- call signalling only (no media server) --------------------------------
  // Server protocol relays `call-request` / `call-accept` / `call-decline` /
  // `call-end` as-is; the client also expects `call-incoming` on request
  // and `call-accepted` / `call-declined` on response, so both are emitted.
  for (const event of ['call-request', 'call-accept', 'call-decline', 'call-end']) {
    socket.on(event, ({ roomId, kind } = {}) => {
      const room = rooms.get(roomId);
      if (!room || !room.users.includes(userId)) {
        return socket.emit('error', { error: 'not in this room' });
      }
      if (kind && !['voice', 'video'].includes(kind)) {
        return socket.emit('error', { error: 'invalid call kind' });
      }
      socket.to(roomId).emit(event, { roomId, kind: kind || 'voice', userId });
      if (event === 'call-request') {
        socket.to(roomId).emit('call-incoming', { roomId, kind: kind || 'voice', from: userId });
      }
      if (event === 'call-accept') socket.to(roomId).emit('call-accepted', { roomId, kind: kind || 'voice', userId });
      if (event === 'call-decline') socket.to(roomId).emit('call-declined', { roomId, kind: kind || 'voice', userId });
    });
  }
  // Client protocol: `call-response {roomId, accepted}`.
  socket.on('call-response', ({ roomId, accepted } = {}) => {
    const room = rooms.get(roomId);
    if (!room || !room.users.includes(userId)) {
      return socket.emit('error', { error: 'not in this room' });
    }
    const kind = room.callKind || 'voice';
    if (accepted) {
      socket.to(roomId).emit('call-accept', { roomId, kind, userId });
      socket.to(roomId).emit('call-accepted', { roomId, kind, userId });
    } else {
      socket.to(roomId).emit('call-decline', { roomId, kind, userId });
      socket.to(roomId).emit('call-declined', { roomId, kind, userId });
    }
  });

  // --- disconnect --------------------------------------------------------------
  socket.on('disconnect', () => {
    removeFromQueue(socket.id);
    lastQueuePrefs.delete(socket.id);
    messageTimestamps.delete(socket.id);
    if (onlineSockets.get(userId) === socket) onlineSockets.delete(userId);
    // Notify any chat partner that this user left.
    for (const [roomId, room] of [...rooms]) {
      if (!room.users.includes(userId)) continue;
      endRoom(roomId, 'partner-left');
      const partnerId = room.users.find((id) => id !== userId);
      const partnerSock = partnerId && onlineSockets.get(partnerId);
      if (partnerSock) partnerSock.emit('partner-left', { roomId, userId });
    }
    console.log(`[disconnect] ${socket.user.name} online=${onlineCount()}`);
  });
});

server.listen(PORT, () => {
  console.log(`You & Me - Talk server listening on port ${PORT}`);
  console.log(`Health: http://localhost:${PORT}/health`);
});
