import express          from 'express';
import { createServer } from 'http';
import { WebSocketServer, WebSocket } from 'ws';
import cors             from 'cors';
import jwt              from 'jsonwebtoken';
import 'dotenv/config';

const app    = express();
const server = createServer(app);           // один HTTP-сервер для всього
const wss    = new WebSocketServer({ server, path: '/ws' });

app.use(cors());
app.use(express.json());

// ── Health check (Render вимагає 2xx на GET /) ─────────────────────────────
app.get('/', (_req, res) => res.json({ status: 'ok' }));

// ── REST endpoint (приклад) ────────────────────────────────────────────────
app.get('/v1/photos', (req, res) => {
  res.json({ photos: [] });
});

// ── SSE endpoint ───────────────────────────────────────────────────────────
app.get('/sse', (req, res) => {
  const token = req.query.token as string;
  // перевір токен тут...

  res.setHeader('Content-Type',  'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection',    'keep-alive');
  res.flushHeaders();

  const interval = setInterval(() => {
    res.write(`data: ${JSON.stringify({ type: 'ping' })}\n\n`);
  }, 25000);

  req.on('close', () => clearInterval(interval));
});

// ── WebSocket ─────────────────────────────────────────────────────────────
// Зберігаємо всіх підключених клієнтів
const clients = new Map<WebSocket, { userId: string }>();

wss.on('connection', (ws, req) => {
  // Токен передається як query param: wss://...?token=xxx
  const url    = new URL(req.url!, `http://${req.headers.host}`);
  const token  = url.searchParams.get('token');

  // Перевірка токена Google або JWT
  let userId = 'anonymous';
  try {
    // якщо ти валідуєш власний JWT:
    // const payload = jwt.verify(token!, process.env.JWT_SECRET!) as any;
    // userId = payload.sub;
    userId = token ? 'verified-user' : 'anonymous';
  } catch {
    ws.close(4001, 'Unauthorized');
    return;
  }

  clients.set(ws, { userId });
  console.log(`[WS] connected: ${userId}`);

  // Ping / Pong — Render не має таймауту, але краще тримати з'єднання живим
  const pingInterval = setInterval(() => {
    if (ws.readyState === WebSocket.OPEN) ws.ping();
  }, 25000);

  ws.on('pong', () => {
    // клієнт живий
  });

  ws.on('message', (raw) => {
    let msg: { type: string; payload?: unknown };
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    console.log(`[WS] message from ${userId}:`, msg.type);

    // Обробка повідомлень від клієнта
    switch (msg.type) {
      case 'ping':
        ws.send(JSON.stringify({ type: 'pong' }));
        break;

      case 'user:typing':
        // розіслати всім крім відправника
        broadcast({ type: 'user:typing', payload: { userId, ...msg.payload as object } }, ws);
        break;

      // додавай свої події тут
    }
  });

  ws.on('close', () => {
    clearInterval(pingInterval);
    clients.delete(ws);
    console.log(`[WS] disconnected: ${userId}`);
  });

  // Привітання при підключенні
  ws.send(JSON.stringify({ type: 'connected', payload: { userId } }));
});

// ── Broadcast хелпер ──────────────────────────────────────────────────────
function broadcast(msg: object, except?: WebSocket) {
  const data = JSON.stringify(msg);
  clients.forEach((_info, client) => {
    if (client !== except && client.readyState === WebSocket.OPEN) {
      client.send(data);
    }
  });
}

// Публічна функція для використання з REST ендпоінтів
export { broadcast };

// ── Graceful shutdown (Render надсилає SIGTERM перед зупинкою) ───────────
process.on('SIGTERM', () => {
  console.log('[SERVER] SIGTERM received — shutting down gracefully');
  // повідомити клієнтів про відключення
  clients.forEach((_info, ws) => {
    ws.send(JSON.stringify({ type: 'server:shutdown', payload: { reason: 'deploy' } }));
    ws.close(1001, 'Server restarting');
  });
  server.close(() => process.exit(0));
});

// ── Start ─────────────────────────────────────────────────────────────────
const PORT = process.env.PORT ?? 3000;   // Render автоматично встановлює PORT
server.listen(PORT, () => {
  console.log(`[SERVER] listening on port ${PORT}`);
});