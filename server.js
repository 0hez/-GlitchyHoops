'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const ROOT = __dirname;
const PORT = Number(process.env.PORT || 10000);

const server = http.createServer((req, res) => {
  const pathname = new URL(req.url, 'http://localhost').pathname;

  let file = pathname === '/'
    ? 'index.html'
    : pathname === '/controller' || pathname === '/controller/'
      ? 'controller.html'
      : pathname.replace(/^\//, '');

  const full = path.resolve(ROOT, file);

  if (!full.startsWith(ROOT + path.sep) &&
      full !== path.join(ROOT, 'index.html')) {
    res.writeHead(403);
    return res.end('Forbidden');
  }

  fs.readFile(full, (err, data) => {
    if (err) {
      res.writeHead(404);
      return res.end('Not found');
    }

    const ext = path.extname(full);

    const types = {
      '.html': 'text/html; charset=utf-8',
      '.js': 'text/javascript; charset=utf-8',
      '.css': 'text/css; charset=utf-8',
      '.glb': 'model/gltf-binary',
      '.png': 'image/png',
      '.jpg': 'image/jpeg',
      '.svg': 'image/svg+xml'
    };

    res.writeHead(200, {
      'Content-Type': types[ext] || 'application/octet-stream',
      'Cache-Control': ext === '.html' ? 'no-store' : 'public, max-age=300'
    });

    res.end(data);
  });
});

const wss = new WebSocket.Server({
  server,
  path: '/ws',
  maxPayload: 4096
});

const rooms = new Map();

function send(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function newCode() {
  let code;

  do {
    code = String(Math.floor(100000 + Math.random() * 900000));
  } while (rooms.has(code));

  return code;
}

function cleanup(ws) {
  const code = ws.roomCode;
  if (!code) return;

  const room = rooms.get(code);
  if (!room) return;

  if (room.game === ws) {
    send(room.controller, { type: 'game-left' });
    rooms.delete(code);
  } else if (room.controller === ws) {
    room.controller = null;
    send(room.game, { type: 'controller-left' });
  }

  ws.roomCode = null;
}

wss.on('connection', ws => {
  ws.isAlive = true;
  ws.messageCount = 0;
  ws.rateWindow = Date.now();

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', raw => {
    const now = Date.now();

    if (now - ws.rateWindow > 1000) {
      ws.rateWindow = now;
      ws.messageCount = 0;
    }

    if (++ws.messageCount > 90) {
      return ws.close(1008, 'Rate limit');
    }

    let msg;

    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (msg.type === 'join' &&
        msg.role === 'game' &&
        !ws.roomCode) {

      const code = newCode();

      rooms.set(code, {
        game: ws,
        controller: null
      });

      ws.roomCode = code;
      ws.role = 'game';

      send(ws, { type: 'room', code });
      return;
    }

    if (msg.type === 'join' &&
        msg.role === 'controller' &&
        !ws.roomCode) {

      const code = String(msg.code || '')
        .replace(/\D/g, '')
        .slice(0, 6);

      const room = rooms.get(code);

      if (!/^\d{6}$/.test(code) ||
          !room ||
          room.controller ||
          room.game.readyState !== WebSocket.OPEN) {

        return send(ws, {
          type: 'error',
          message: 'Invalid or expired pairing code.'
        });
      }

      room.controller = ws;
      ws.roomCode = code;
      ws.role = 'controller';

      send(ws, { type: 'paired' });
      send(room.game, { type: 'paired' });

      return;
    }

    if (msg.type === 'input' &&
        ws.role === 'controller' &&
        ws.roomCode) {

      const room = rooms.get(ws.roomCode);

      if (!room || room.controller !== ws) return;

      const d = msg.data || {};

      const axes = Array.isArray(d.axes)
        ? d.axes.slice(0, 4).map(v =>
            Math.max(-1, Math.min(1, Number(v) || 0)))
        : [0, 0, 0, 0];

      const buttons = Array.isArray(d.buttons)
        ? d.buttons.slice(0, 17).map(Boolean)
        : [];

      const triggers = Array.isArray(d.triggers)
        ? d.triggers.slice(0, 2).map(v =>
            Math.max(0, Math.min(1, Number(v) || 0)))
        : [0, 0];

      send(room.game, {
        type: 'input',
        data: { axes, buttons, triggers }
      });
    }
  });

  ws.on('close', () => cleanup(ws));
  ws.on('error', () => cleanup(ws));
});

const heartbeat = setInterval(() => {
  wss.clients.forEach(ws => {
    if (!ws.isAlive) {
      cleanup(ws);
      return ws.terminate();
    }

    ws.isAlive = false;
    ws.ping();
  });
}, 25000);

server.on('close', () => clearInterval(heartbeat));

server.listen(PORT, '0.0.0.0', () => {
  console.log(`GlitchyHoops controller bridge listening on ${PORT}`);
});
