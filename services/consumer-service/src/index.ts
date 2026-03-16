import dotenv from 'dotenv';
import express from 'express';
import { Kafka, logLevel } from 'kafkajs';
import { Pool } from 'pg';
import winston from 'winston';

dotenv.config();

const PORT = Number(process.env.PORT || 3002);
const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');
const clientId = process.env.KAFKA_CLIENT_ID || 'consumer-service';
const groupId = process.env.KAFKA_CONSUMER_GROUP || 'notification-consumers';
const notificationsTopic = process.env.NOTIFICATIONS_TOPIC || 'notifications';
const failedTopic = process.env.FAILED_NOTIFICATIONS_TOPIC || 'failed-notifications';
const databaseUrl = process.env.DATABASE_URL || 'postgresql://echo:echo@localhost:5432/echonotify';
const websocketGatewayUrl = process.env.WEBSOCKET_GATEWAY_URL || 'http://localhost:3001';
const internalApiKey = process.env.INTERNAL_API_KEY || 'super-secret-key';
const maxAttempts = Number(process.env.MAX_DELIVERY_ATTEMPTS || 3);

const logger = winston.createLogger({
  level: process.env.LOG_LEVEL || 'info',
  format: winston.format.json(),
  transports: [new winston.transports.Console()],
});

const app = express();
const pool = new Pool({ connectionString: databaseUrl });
const kafka = new Kafka({ clientId, brokers, logLevel: logLevel.NOTHING });
const consumer = kafka.consumer({ groupId });
const producer = kafka.producer();

app.get('/health', async (_req, res) => {
  try {
    await pool.query('SELECT 1');
    res.status(200).json({ status: 'ok', service: 'consumer-service' });
  } catch (error: any) {
    res.status(500).json({ status: 'error', message: error.message });
  }
});

type NotificationMessage = {
  eventId: string;
  userId: string;
  type: string;
  title: string;
  message: string;
  payload: Record<string, unknown>;
  correlationId?: string;
  createdAt: string;
};

function sleep(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function upsertNotification(notification: NotificationMessage) {
  const query = `
    INSERT INTO notifications (
      event_id, user_id, type, title, message, payload, status, attempt_count, correlation_id
    )
    VALUES ($1, $2, $3, $4, $5, $6::jsonb, 'PENDING', 0, $7)
    ON CONFLICT (event_id)
    DO UPDATE SET
      title = EXCLUDED.title,
      message = EXCLUDED.message,
      payload = EXCLUDED.payload,
      updated_at = NOW()
    RETURNING *;
  `;

  const values = [
    notification.eventId,
    notification.userId,
    notification.type,
    notification.title,
    notification.message,
    JSON.stringify(notification.payload || {}),
    notification.correlationId || null,
  ];

  return pool.query(query, values);
}

async function updateDeliveryState(eventId: string, status: 'DELIVERED' | 'UNREAD' | 'FAILED', attemptCount: number) {
  const query = `
    UPDATE notifications
    SET status = $2,
        attempt_count = $3,
        last_attempt_at = NOW(),
        delivered_at = CASE WHEN $2 = 'DELIVERED' THEN NOW() ELSE delivered_at END,
        updated_at = NOW()
    WHERE event_id = $1
  `;
  await pool.query(query, [eventId, status, attemptCount]);
}

async function tryRealtimeDelivery(notification: NotificationMessage, attemptCount: number) {
  const response = await fetch(`${websocketGatewayUrl}/internal/deliver`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-internal-api-key': internalApiKey,
    },
    body: JSON.stringify({
      ...notification,
      attemptCount,
    }),
  });

  if (!response.ok) {
    throw new Error(`Gateway responded with status ${response.status}`);
  }

  return response.json() as Promise<{ delivered: boolean; reason?: string }>;
}

async function sendToDlq(notification: NotificationMessage, attemptCount: number, reason: string) {
  await producer.send({
    topic: failedTopic,
    messages: [
      {
        key: notification.userId,
        value: JSON.stringify({
          ...notification,
          attemptCount,
          failedAt: new Date().toISOString(),
          reason,
        }),
        headers: {
          correlationId: notification.correlationId || '',
        },
      },
    ],
  });
}

async function processNotification(notification: NotificationMessage) {
  await upsertNotification(notification);

  let delivered = false;
  let failureReason = 'UNKNOWN';

  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    try {
      const result = await tryRealtimeDelivery(notification, attempt);

      if (result.delivered) {
        delivered = true;
        await updateDeliveryState(notification.eventId, 'DELIVERED', attempt);
        logger.info({
          message: 'Notification delivered',
          eventId: notification.eventId,
          userId: notification.userId,
          attempt,
          correlationId: notification.correlationId,
        });
        break;
      }

      failureReason = result.reason || 'CLIENT_NOT_CONNECTED';
      await updateDeliveryState(notification.eventId, 'UNREAD', attempt);

      if (attempt < maxAttempts) {
        const delayMs = Math.pow(2, attempt) * 1000;
        logger.warn({
          message: 'Realtime delivery failed, retrying',
          eventId: notification.eventId,
          attempt,
          delayMs,
          reason: failureReason,
          correlationId: notification.correlationId,
        });
        await sleep(delayMs);
      }
    } catch (error: any) {
      failureReason = error.message || 'DELIVERY_ERROR';
      await updateDeliveryState(notification.eventId, 'UNREAD', attempt);

      if (attempt < maxAttempts) {
        const delayMs = Math.pow(2, attempt) * 1000;
        logger.warn({
          message: 'Gateway call failed, retrying',
          eventId: notification.eventId,
          attempt,
          delayMs,
          reason: failureReason,
          correlationId: notification.correlationId,
        });
        await sleep(delayMs);
      }
    }
  }

  if (!delivered) {
    const finalStatus = ['CLIENT_NOT_CONNECTED', 'SOCKET_NOT_FOUND', 'ACK_TIMEOUT'].includes(failureReason)
      ? 'UNREAD'
      : 'FAILED';

    await updateDeliveryState(notification.eventId, finalStatus, maxAttempts);
    await sendToDlq(notification, maxAttempts, failureReason);
    logger.error({
      message: 'Notification sent to DLQ',
      eventId: notification.eventId,
      userId: notification.userId,
      attempts: maxAttempts,
      reason: failureReason,
      finalStatus,
      correlationId: notification.correlationId,
    });
  }
}

async function start() {
  await pool.query('SELECT 1');
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: notificationsTopic, fromBeginning: false });

  await consumer.run({
    autoCommit: true,
    eachMessage: async ({ message, partition }) => {
      if (!message.value) {
        return;
      }

      const notification = JSON.parse(message.value.toString()) as NotificationMessage;

      logger.info({
        message: 'Notification consumed',
        eventId: notification.eventId,
        userId: notification.userId,
        partition,
        correlationId: notification.correlationId,
      });

      await processNotification(notification);
    },
  });

  app.listen(PORT, () => {
    logger.info({ message: 'consumer-service listening', port: PORT });
  });
}

start().catch((error) => {
  logger.error({ message: 'consumer-service failed to start', error: error.message });
  process.exit(1);
});
