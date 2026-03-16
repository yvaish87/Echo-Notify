import cors from 'cors';
import dotenv from 'dotenv';
import express, { Request, Response } from 'express';
import http from 'http';
import { Pool } from 'pg';
import { Server } from 'socket.io';
import winston from 'winston';

dotenv.config();

const PORT = Number(process.env.PORT || 3001);
const databaseUrl = process.env.DATABASE_URL || 'postgresql://echo:echo@localhost:5432/echonotify';
const ackTimeoutMs = Number(process.env.DELIVERY_ACK_TIMEOUT_MS || 3000);
const internalApiKey = process.env.INTERNAL_API_KEY || 'super-secret-key';

const logger = winston.createLogger({
  level: process.env.LOG_LEVEL || 'info',
  format: winston.format.json(),
  transports: [new winston.transports.Console()],
});

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
  },
});

const pool = new Pool({ connectionString: databaseUrl });

const userSockets = new Map<string, Set<string>>();

function attachSocket(userId: string, socketId: string) {
  const existing = userSockets.get(userId) || new Set<string>();
  existing.add(socketId);
  userSockets.set(userId, existing);
}

function detachSocket(userId: string, socketId: string) {
  const sockets = userSockets.get(userId);
  if (!sockets) return;
  sockets.delete(socketId);
  if (sockets.size === 0) {
    userSockets.delete(userId);
  }
}

io.use((socket, next) => {
  const userId = socket.handshake.auth?.userId || socket.handshake.query?.userId;
  if (!userId || typeof userId !== 'string') {
    return next(new Error('userId is required'));
  }
  socket.data.userId = userId;
  next();
});

io.on('connection', (socket) => {
  const userId = socket.data.userId as string;
  attachSocket(userId, socket.id);

  logger.info({
    message: 'Socket connected',
    userId,
    socketId: socket.id,
  });

  socket.on('disconnect', () => {
    detachSocket(userId, socket.id);
    logger.info({
      message: 'Socket disconnected',
      userId,
      socketId: socket.id,
    });
  });
});

app.get('/health', async (_req: Request, res: Response) => {
  try {
    await pool.query('SELECT 1');
    res.status(200).json({ status: 'ok', service: 'websocket-gateway' });
  } catch (error: any) {
    res.status(500).json({ status: 'error', message: error.message });
  }
});

app.post('/internal/deliver', async (req: Request, res: Response) => {
  if (req.header('x-internal-api-key') !== internalApiKey) {
    return res.status(401).json({ delivered: false, reason: 'UNAUTHORIZED' });
  }

  const notification = req.body as {
    eventId: string;
    userId: string;
    type: string;
    title: string;
    message: string;
    payload: Record<string, unknown>;
    correlationId?: string;
    attemptCount?: number;
    createdAt: string;
  };

  const sockets = userSockets.get(notification.userId);

  if (!sockets || sockets.size === 0) {
    return res.status(200).json({ delivered: false, reason: 'CLIENT_NOT_CONNECTED' });
  }

  const socketId = Array.from(sockets)[0];
  const target = io.sockets.sockets.get(socketId);

  if (!target) {
    return res.status(200).json({ delivered: false, reason: 'SOCKET_NOT_FOUND' });
  }

  try {
    const acknowledged = await new Promise<boolean>((resolve) => {
      const timer = setTimeout(() => resolve(false), ackTimeoutMs);

      target.emit('notification', notification, (ack: { received?: boolean } | undefined) => {
        clearTimeout(timer);
        resolve(Boolean(ack?.received));
      });
    });

    if (!acknowledged) {
      return res.status(200).json({ delivered: false, reason: 'ACK_TIMEOUT' });
    }

    return res.status(200).json({ delivered: true });
  } catch (error: any) {
    logger.error({
      message: 'Socket delivery error',
      error: error.message,
      eventId: notification.eventId,
      correlationId: notification.correlationId,
    });

    return res.status(200).json({ delivered: false, reason: 'SOCKET_DELIVERY_ERROR' });
  }
});

app.get('/users/:userId/notifications', async (req: Request, res: Response) => {
  const { userId } = req.params;
  const status = String(req.query.status || 'UNREAD');
  const limit = Number(req.query.limit || 20);
  const offset = Number(req.query.offset || 0);

  const query = `
    SELECT id, event_id AS "eventId", user_id AS "userId", type, title, message, payload, status,
           attempt_count AS "attemptCount", delivered_at AS "deliveredAt", read_at AS "readAt",
           correlation_id AS "correlationId", created_at AS "createdAt", updated_at AS "updatedAt"
    FROM notifications
    WHERE user_id = $1 AND status = $2
    ORDER BY created_at DESC
    LIMIT $3 OFFSET $4
  `;

  const result = await pool.query(query, [userId, status, limit, offset]);
  res.status(200).json(result.rows);
});

app.patch('/notifications/:id/read', async (req: Request, res: Response) => {
  const { id } = req.params;

  const query = `
    UPDATE notifications
    SET status = 'READ',
        read_at = NOW(),
        updated_at = NOW()
    WHERE id = $1
    RETURNING id, event_id AS "eventId", user_id AS "userId", status, read_at AS "readAt"
  `;

  const result = await pool.query(query, [id]);

  if (result.rowCount === 0) {
    return res.status(404).json({ error: 'Notification not found' });
  }

  return res.status(200).json(result.rows[0]);
});

server.listen(PORT, () => {
  logger.info({ message: 'websocket-gateway listening', port: PORT });
});
