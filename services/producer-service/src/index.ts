import cors from 'cors';
import dotenv from 'dotenv';
import express, { Request, Response } from 'express';
import { Kafka, logLevel, Message } from 'kafkajs';
import winston from 'winston';
import { randomUUID } from 'crypto';
import { z } from 'zod';

dotenv.config();

const PORT = Number(process.env.PORT || 3000);
const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');
const clientId = process.env.KAFKA_CLIENT_ID || 'producer-service';
const notificationsTopic = process.env.NOTIFICATIONS_TOPIC || 'notifications';

const logger = winston.createLogger({
  level: process.env.LOG_LEVEL || 'info',
  format: winston.format.json(),
  transports: [new winston.transports.Console()],
});

const kafka = new Kafka({
  clientId,
  brokers,
  logLevel: logLevel.NOTHING,
});

const producer = kafka.producer();

const notificationSchema = z.object({
  eventId: z.string().min(1).optional(),
  userId: z.string().min(1),
  type: z.string().min(1),
  title: z.string().min(1),
  message: z.string().min(1),
  payload: z.record(z.any()).optional().default({}),
});

const app = express();
app.use(cors());
app.use(express.json());

app.get('/health', async (_req: Request, res: Response) => {
  res.status(200).json({ status: 'ok', service: 'producer-service' });
});

app.post('/notifications', async (req: Request, res: Response) => {
  try {
    const correlationId = (req.header('x-correlation-id') || randomUUID()).toString();
    const parsed = notificationSchema.parse(req.body);

    const body = {
      eventId: parsed.eventId || randomUUID(),
      userId: parsed.userId,
      type: parsed.type,
      title: parsed.title,
      message: parsed.message,
      payload: parsed.payload || {},
      correlationId,
      createdAt: new Date().toISOString(),
    };

    const message: Message = {
      key: body.userId,
      value: JSON.stringify(body),
      headers: {
        correlationId,
      },
    };

    await producer.send({
      topic: notificationsTopic,
      messages: [message],
    });

    logger.info({
      message: 'Notification accepted',
      correlationId,
      topic: notificationsTopic,
      userId: body.userId,
      eventId: body.eventId,
    });

    res.status(202).json({
      status: 'accepted',
      correlationId,
      eventId: body.eventId,
      topic: notificationsTopic,
    });
  } catch (error: any) {
    logger.error({
      message: 'Failed to publish notification',
      error: error?.message || 'Unknown error',
    });

    if (error?.issues) {
      return res.status(400).json({
        error: 'Validation failed',
        details: error.issues,
      });
    }

    return res.status(500).json({ error: 'Failed to publish notification' });
  }
});

async function start() {
  await producer.connect();
  app.listen(PORT, () => {
    logger.info({ message: 'producer-service listening', port: PORT });
  });
}

start().catch((error) => {
  logger.error({ message: 'producer-service failed to start', error: error.message });
  process.exit(1);
});
