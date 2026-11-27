# You & Me - Talk — Server

Real-time backend for **You & Me - Talk**, a Love Talk style random
stranger chat app. Node.js 22+, Express + Socket.io only — no paid
database, no external services. Accounts and chat records persist in
JSON files under `data/` (`users.json`, `chats.json`), saved on change,
so a restart keeps accounts.

> **Note on Railway:** Railway's filesystem is ephemeral, so
> `data/*.json` will NOT survive a redeploy or restart there. This is
> fine for a demo / MVP; add a real database before relying on
> Railway persistence in production. `data/` is gitignored except
> `.gitkeep` for this reason.

## Run locally

```bash
npm install
npm start          # listens on PORT (default 3000)
```

Optional: copy `.env.example` to `.env` and set `PORT` /
`TOKEN_SECRET`. The default `TOKEN_SECRET` is a dev placeholder only —
**change it in production**. It is not a real user credential.

Check it is up:

```bash
curl http://localhost:3000/health
# {"ok":true,"online":0,"queued":0}
```

## Test with two terminals

Terminal 1 — start the server on a test port:

```bash
PORT=3101 npm start
```

Terminal 2 — run the automated test client (registers two users,
logs in, matches them, exchanges 2 messages, tests typing + read
receipts, call signalling, `next`, report and block):

```bash
BASE_URL=http://localhost:3101 npm test
# PASS/FAIL lines, then ALL CHECKS PASSED
```

Or run both against the default port 3000: `npm start` in one
terminal, `npm test` in the other.

## Client compatibility (important)

The server-ready web client (`webapp-with-server.html`, in this same
folder) speaks a slightly different protocol from the server's native
one, and **the server now speaks both**:

- Client `message` `{roomId, type, content, clientId}` is accepted
  alongside server `chat-message` `{text, dataUrl}`; the partner gets
  both `chat-message` and `message`, and the sender gets a `message`
  echo (matched via `clientId`) to upgrade ✓ → ✓✓.
- Client `read` is an alias of `message-read`; `call-response
  {accepted}` maps to `call-accepted` / `call-declined`;
  `call-request` also emits `call-incoming`; `next` also emits
  `partner-next`; `join-queue` also emits `queue-status`.
- Extra REST endpoints for the client: `GET /api/me`, `POST
  /api/guest`, `GET /api/online`, `GET /api/rooms` (all bare arrays
  where the client expects arrays). `/api/nearby` returns a bare
  array with `distance` + `distanceText`.

Test the client protocol separately (16 checks):

```bash
PORT=3101 npm start
BASE_URL=http://localhost:3101 npm run test:compat
# Result: 16 passed, 0 failed
```

Or run everything: `npm run test:all` (needs the server running
first, e.g. `PORT=3101 npm start` in another terminal).

## HTTP API

| Method | Endpoint | Description |
| --- | --- | --- |
| GET | `/` | Tiny status page |
| GET | `/health` | `{ok:true, online:N, queued:M}` |
| GET | `/api/stats` | `{users, online, queued, rooms, chats, reports}` |
| POST | `/api/register` | `{name,email,password,age,gender,country,language,interests[]}` → `{token, user}`. Passwords hashed with bcryptjs. Age must be 18+. |
| POST | `/api/login` | `{email,password}` → `{token, user}` |
| GET | `/api/nearby?country=Pakistan` | Online users with an approximate distance label (`Near` for the same country, `~X km approx` from a small country-distance table, `Far` otherwise). Never exact GPS. |
| POST | `/api/report` | `{reporterId, targetId, reason}` — stored in `data/chats.json` |
| POST | `/api/block` | `{userId, targetId}` — blocked users are never matched; an active room between them is ended |

## Socket.io events

Connect with the login token:

```js
const socket = io('http://localhost:3000', { auth: { token } });
```

Client → server:

| Event | Payload | Description |
| --- | --- | --- |
| `join-queue` | `{country, language, interests[]}` | Enter random matching. Prefers same country/language + shared interests, otherwise any waiting user. |
| `chat-message` | `{roomId, type:'text'\|'photo'\|'voice', text, dataUrl, duration}` | Relayed to the partner only. Max 2000 chars, ~2 MB data URL cap, ~20 messages/min per socket. |
| `typing` | `{roomId, typing:bool}` | Typing indicator, relayed to partner |
| `message-read` | `{roomId, messageId}` | Read receipt, relayed to partner |
| `next` | `{roomId}` | Ends the room and re-queues the requester |
| `end-chat` | `{roomId}` | Ends the room for both |
| `call-request` / `call-accept` / `call-decline` / `call-end` | `{roomId, kind:'voice'\|'video'}` | Call signalling only — no media server |

Server → client:

| Event | Payload |
| --- | --- |
| `matched` | `{roomId, partner:{id,name,age,gender,country,interests}}` |
| `queued` | `{queued:N}` |
| `chat-message` | `{messageId, roomId, from, type, text, dataUrl, duration, createdAt}` |
| `message-sent` | `{messageId, roomId}` (ack to the sender) |
| `typing` | `{roomId, userId, typing}` |
| `message-read` | `{roomId, messageId, userId}` |
| `chat-ended` | `{roomId, reason}` |
| `partner-left` | `{roomId, userId}` (on disconnect) |
| `error` | `{error}` (e.g. not in room, too long, rate limited) |

## Deploy

- **Railway:** `railway.json` uses Nixpacks with `startCommand: node server.js`.
  Set `TOKEN_SECRET` in Railway variables.
- **Heroku / similar:** `Procfile` contains `web: node server.js`.

> CORS is open (`origin: '*'`) for development. Restrict it to the
> app's real origin before production use.

## Files

- `server.js` — the whole server (HTTP + Socket.io + persistence)
- `test-client.js` — automated end-to-end test (`npm test`)
- `package.json` — scripts: `start` (`node server.js`), `test` (`node test-client.js`)
- `railway.json`, `Procfile`, `.env.example`, `.gitignore`
- `data/users.json`, `data/chats.json` — created on first run
