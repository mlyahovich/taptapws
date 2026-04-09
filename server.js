/**
 * TapTap WebSocket signaling server
 * ================================
 * Matches the Expo app types in `TapTapPulseCommand`:
 *   { id, roomId, fromDeviceId, pulseCount, sentAtMs }
 *
 * Connect (query params):
 *   ws://HOST:PORT/?room=demo&device=dev-abc123
 * Optional shared secret:
 *   &key=YOUR_SECRET   (must match env TAPTAP_WS_KEY if set)
 *
 * Client → server (JSON text frame):
 *   { "type": "pulse", "pulseCount": 2 }
 *   roomId / fromDeviceId are taken from the connection URL (not from body).
 *
 * Server → all clients in the same room (including sender — app filters loopback):
 *   { "type": "pulse", "id": "...", "roomId": "demo", "fromDeviceId": "dev-abc",
 *     "pulseCount": 2, "sentAtMs": 1710000000000 }
 *
 * Health (HTTP):
 *   GET /  or  GET /health  → { "ok": true, "service": "taptap-ws" }
 *
 * Env:
 *   PORT              — default 8080 (Render etc. inject this)
 *   TAPTAP_WS_KEY     — optional; if set, clients must pass ?key=
 *   TAPTAP_MAX_PULSE  — optional cap (default 50)
 *   TAPTAP_RATE_PER_MIN — max pulses per device per minute (default 60)
 */

'use strict';

const http = require('http');
const { randomBytes } = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT) || 8080;
const SHARED_KEY = process.env.TAPTAP_WS_KEY || '';
const MAX_PULSE = Math.min(100, Math.max(1, Number(process.env.TAPTAP_MAX_PULSE) || 50));
const RATE_PER_MIN = Math.max(10, Number(process.env.TAPTAP_RATE_PER_MIN) || 60);

/** @type {Map<string, Map<string, import('ws').WebSocket>>} */
const rooms = new Map();

/** @type {Map<string, number[]>} deviceId -> timestamps ms (for rate limit) */
const rateBuckets = new Map();

function makeId() {
  return `${Date.now().toString(36)}-${randomBytes(6).toString('hex')}`;
}

function getOrCreateRoom(roomId) {
  let m = rooms.get(roomId);
  if (!m) {
    m = new Map();
    rooms.set(roomId, m);
  }
  return m;
}

function pruneRate(deviceId, now) {
  const windowMs = 60_000;
  let arr = rateBuckets.get(deviceId);
  if (!arr) {
    arr = [];
    rateBuckets.set(deviceId, arr);
  }
  const cutoff = now - windowMs;
  while (arr.length && arr[0] < cutoff) arr.shift();
  return arr;
}

function allowPulse(deviceId, now) {
  const arr = pruneRate(deviceId, now);
  if (arr.length >= RATE_PER_MIN) return false;
  arr.push(now);
  return true;
}

function safeClose(ws, code, reason) {
  try {
    ws.close(code, reason);
  } catch {
    ws.terminate();
  }
}

function parseQuery(reqUrl, hostHeader) {
  const base = hostHeader ? `http://${hostHeader}` : 'http://localhost';
  let u;
  try {
    u = new URL(reqUrl, base);
  } catch {
    return null;
  }
  const room = (u.searchParams.get('room') || 'demo').trim() || 'demo';
  const device = (u.searchParams.get('device') || '').trim();
  const key = u.searchParams.get('key') || '';
  return { room, device, key };
}

function broadcastRoom(roomId, payload) {
  const room = rooms.get(roomId);
  if (!room) return;
  const raw = JSON.stringify(payload);
  for (const ws of room.values()) {
    if (ws.readyState === WebSocket.OPEN) {
      try {
        ws.send(raw);
      } catch {
        /* ignore */
      }
    }
  }
}

function attachClient(ws, roomId, deviceId) {
  const room = getOrCreateRoom(roomId);
  const existing = room.get(deviceId);
  if (existing && existing !== ws) {
    try {
      existing.close(4002, 'replaced by new connection');
    } catch {
      existing.terminate();
    }
  }
  room.set(deviceId, ws);
  ws.__taptap = { roomId, deviceId };

  ws.on('close', () => {
    const meta = ws.__taptap;
    if (!meta) return;
    const r = rooms.get(meta.roomId);
    if (!r) return;
    if (r.get(meta.deviceId) === ws) r.delete(meta.deviceId);
    if (r.size === 0) rooms.delete(meta.roomId);
  });

  ws.on('error', () => {
    /* close handler cleans up */
  });
}

const server = http.createServer((req, res) => {
  const path = (req.url || '').split('?')[0];
  if (path === '/' || path === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: true, service: 'taptap-ws', rooms: rooms.size }));
    return;
  }
  res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify({ ok: false, error: 'not found' }));
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws, req) => {
  const q = parseQuery(req.url || '/', req.headers.host);
  if (!q) {
    safeClose(ws, 4000, 'bad url');
    return;
  }
  if (!q.device) {
    safeClose(ws, 4000, 'device query required');
    return;
  }
  if (SHARED_KEY && q.key !== SHARED_KEY) {
    safeClose(ws, 4001, 'unauthorized');
    return;
  }

  attachClient(ws, q.room, q.device);

  ws.on('message', (data, isBinary) => {
    if (isBinary) return;
    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ type: 'error', message: 'invalid json' }));
      }
      return;
    }

    if (msg.type !== 'pulse') {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ type: 'error', message: 'unknown type' }));
      }
      return;
    }

    const n = Number(msg.pulseCount);
    if (!Number.isFinite(n) || n < 1 || n > MAX_PULSE) {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ type: 'error', message: `pulseCount 1..${MAX_PULSE}` }));
      }
      return;
    }

    const meta = ws.__taptap;
    if (!meta) return;

    const now = Date.now();
    if (!allowPulse(meta.deviceId, now)) {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ type: 'error', message: 'rate limited' }));
      }
      return;
    }

    const cmd = {
      type: 'pulse',
      id: makeId(),
      roomId: meta.roomId,
      fromDeviceId: meta.deviceId,
      pulseCount: Math.floor(n),
      sentAtMs: now,
    };

    broadcastRoom(meta.roomId, cmd);
  });
});

server.listen(PORT, () => {
  console.log(`[taptap-ws] http://0.0.0.0:${PORT}  ws://0.0.0.0:${PORT}/?room=demo&device=YOUR_ID`);
  if (SHARED_KEY) console.log('[taptap-ws] TAPTAP_WS_KEY is set — clients must pass ?key=');
});
