# EchoNotify

EchoNotify is a portfolio-ready, high-throughput notification platform that ingests events through a REST API, buffers them with Kafka, attempts real-time delivery through Socket.IO WebSockets, retries failures with exponential backoff, routes unrecoverable notifications to a Dead Letter Queue, and stores a full audit trail in PostgreSQL.

## Why this project stands out

- **Event-driven architecture** with Kafka for traffic smoothing and decoupled processing
- **Per-user ordering** using `userId` as the Kafka message key
- **WebSocket-first delivery** with durable inbox recovery for offline users
- **Senior-level resilience** with exponential backoff and DLQ handling
- **Production touches** including Docker Compose, health checks, structured logging, and load testing

## Architecture

```mermaid
flowchart LR
    A[Client / Upstream Service] --> B[Producer API :3000]
    B --> C[Kafka topic: notifications]
    C --> D[Consumer Service :3002]
    D --> E[(PostgreSQL)]
    D --> F[WebSocket Gateway :3001]
    F --> G[Frontend / Socket.IO Client]

    D -->|Retry 2^n seconds| F
    D -->|After 3 failures| H[Kafka topic: failed-notifications]
    G --> I[Unread Notifications API]
    I --> E
```

## Services

### 1) Producer API
Accepts notification requests and publishes them to Kafka.

- `POST /notifications`
- `GET /health`

### 2) Consumer Service
Consumes notifications from Kafka, persists them, attempts live delivery, retries failures, and sends exhausted messages to the DLQ.

- `GET /health`

### 3) WebSocket Gateway
Maintains user socket connections, emits notifications in real time, exposes unread inbox APIs, and marks notifications as read.

- `GET /health`
- `GET /users/:userId/notifications?status=UNREAD&limit=20&offset=0`
- `PATCH /notifications/:id/read`

## Kafka partitioning and ordering

Notifications are produced with `userId` as the Kafka message key. This ensures all notifications for a specific user land in the same partition, preserving **per-user ordering** while still allowing **horizontal scaling** with multiple partitions and consumer instances.

## Delivery flow

1. Client sends notification to the Producer API.
2. Producer validates the request and publishes the event to Kafka.
3. Consumer receives the message and upserts a notification record in PostgreSQL.
4. Consumer calls the WebSocket Gateway to attempt real-time delivery.
5. If the target user is connected and acknowledges the event, the notification is marked `DELIVERED`.
6. If delivery fails, the consumer retries with exponential backoff (`2^n` seconds).
7. After 3 failed attempts, the message is sent to the `failed-notifications` Kafka topic and the record is marked `FAILED`.
8. Users who were offline can fetch unread notifications from the inbox API after login.

## Status lifecycle

- `PENDING`
- `DELIVERED`
- `UNREAD`
- `READ`
- `FAILED`

`UNREAD` is used for notifications persisted for a user but not yet consumed in real time. In disconnect scenarios, the event can still be routed to the DLQ for secondary inspection while remaining available in the inbox.

## Idempotency

Each request may carry an `eventId`. The database enforces uniqueness on `event_id`. Repeated submits with the same `eventId` are treated as idempotent.

## Project structure

```text
echonotify/
├── infra/
│   └── postgres/init.sql
├── load-test/
│   └── k6-script.js
├── services/
│   ├── producer-service/
│   ├── consumer-service/
│   └── websocket-gateway/
├── docker-compose.yml
└── README.md
```

## Quick start

### Prerequisites
- Docker
- Docker Compose

### Run everything
```bash
docker compose up --build
```

### URLs
- Producer API: `http://localhost:3000`
- WebSocket Gateway / Inbox API: `http://localhost:3001`
- Consumer Health: `http://localhost:3002/health`
- Kafka UI: `http://localhost:8080`

## Example API call

```bash
curl --location 'http://localhost:3000/notifications' \
--header 'Content-Type: application/json' \
--data '{
  "eventId": "evt-1001",
  "userId": "user-42",
  "type": "ORDER_STATUS",
  "title": "Order shipped",
  "message": "Your order #1001 has been shipped",
  "payload": {
    "orderId": 1001,
    "status": "SHIPPED"
  }
}'
```

## Socket.IO client example

```html
<script src="https://cdn.socket.io/4.7.5/socket.io.min.js"></script>
<script>
  const socket = io("http://localhost:3001", {
    auth: { userId: "user-42" }
  });

  socket.on("connect", () => {
    console.log("connected", socket.id);
  });

  socket.on("notification", (notification, ack) => {
    console.log("notification received", notification);
    ack({ received: true });
  });
</script>
```

## Inbox APIs

### Fetch unread notifications
```bash
curl 'http://localhost:3001/users/user-42/notifications?status=UNREAD&limit=20&offset=0'
```

### Mark a notification as read
```bash
curl --request PATCH 'http://localhost:3001/notifications/<notification-id>/read'
```

## Load testing

A k6 script is included to simulate **1,000 notifications per second**.

```bash
docker run --rm --network host -i grafana/k6 run - < load-test/k6-script.js
```

## Observability

- Structured JSON logs with Winston
- Health check endpoint on each service
- Correlation IDs for request tracing
- Kafka UI for topic inspection

## Security notes for production hardening

This portfolio project keeps the setup intentionally simple. In a production deployment, consider:

- authenticating the Producer API
- securing internal delivery endpoints with mTLS or signed service tokens
- rate limiting and schema validation at the edge
- using a Redis adapter or sticky sessions for multi-instance Socket.IO deployment
- adding OpenTelemetry tracing and metrics
- using Kafka retry topics for large-scale retry orchestration instead of in-process delay

## Suggested demo flow for interviews

1. Start the stack with Docker Compose.
2. Connect a browser client to the WebSocket Gateway with `userId = user-42`.
3. Send a notification to the Producer API and show instant delivery.
4. Disconnect the WebSocket client.
5. Send more notifications and show failed live delivery / retries.
6. Fetch unread notifications from the inbox API.
7. Inspect the `failed-notifications` topic in Kafka UI.

## Suggested resume bullets

- Built a high-throughput event-driven notification engine using **Node.js, Kafka, Socket.IO, and PostgreSQL** with real-time delivery, offline inbox recovery, and full auditability.
- Implemented **partition-aware Kafka publishing** using `userId` as the message key to preserve per-user ordering while supporting horizontal scaling.
- Designed resilient delivery with **exponential backoff retries**, **DLQ routing**, and persistent delivery state tracking to avoid notification loss during client disconnects.
- Dockerized the full system and added **health checks**, **structured logging**, and a **k6 load test** to validate stability under burst traffic.

## License

MIT

## Demo client

A simple browser demo client is included as `demo-client.html`. Open it in a browser, connect as a user, and send notifications through the Producer API to demonstrate live delivery and inbox recovery.
