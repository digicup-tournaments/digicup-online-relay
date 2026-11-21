# LiveService (`digicup-online-relay`) — Online User Presence

**LiveService** is a standalone Node.js microservice built with TypeScript (strict mode), NestJS, Socket.IO, Redis, and RabbitMQ for real-time online user presence tracking.

PostgreSQL and Drizzle ORM are included as an optional foundational layer disabled by default (`DATABASE_ENABLED=false`), while **Redis is the sole authoritative store for presence state**.

Docker and shared infrastructure (`nginx`, `digicup_postgres`, `digicup_redis`, `digicup_rabbitmq`) are managed centrally in the sibling **`../digicup-bootstrap`** repository (`projects/digicup-online-relay/`), matching `digicup-web` and `digicup-monolith`.

---

## 1. Architecture Overview

LiveService uses a **Modular Monolith with Clean Architecture and DDD principles**:

```text
src/
├── main.ts
├── app.module.ts
│
├── modules/
│   └── presence/
│       ├── domain/
│       │   ├── entities/          # Pure domain entities, types, and user/connection ID validation
│       │   ├── events/            # PresenceStatusChangedEvent & PresenceEventPublisher port
│       │   └── repositories/      # PresenceRepository port interface
│       │
│       ├── application/
│       │   ├── dto/               # Zod handshake/command DTO validation
│       │   └── services/          # PresenceService & periodic PresenceReconciliationService
│       │
│       ├── infrastructure/
│       │   └── persistence/       # RedisPresenceRepository & atomic Redis Lua scripts
│       │
│       └── presentation/
│           └── websocket/         # Socket.IO PresenceGateway (transport & lease heartbeat)
│
├── integrations/
│   └── monolith/
│       ├── contracts/             # Zod schema & mapper for presence.updated RabbitMQ contract
│       └── publishers/            # MonolithPresencePublisher (non-blocking FIFO retry queue)
│
├── infrastructure/
│   ├── config/                    # Zod environment validation
│   ├── database/                  # PostgreSQL + Drizzle ORM foundation (not used for presence)
│   ├── health/                    # GET /liveserver/health (and /health) endpoint
│   ├── rabbitmq/                  # RabbitMqPublisherPort + amqplib ConfirmChannel adapter
│   ├── redis/                     # RedisClientPort + ioredis adapter
│   └── websocket/                 # Custom SocketIoAdapter
│
├── shared/
│   └── errors/                    # Domain error hierarchy
│
└── testing/
    ├── controllers/               # Dev/test-only GET /liveserver/overview, GET /liveserver/client/:id, and /dashboard namespace
    └── views/
        ├── server.html            # Plain HTML/CSS/JS live monitoring dashboard
        └── client.html            # Plain HTML/CSS/JS simulated user client
```

### Key Design Decisions

1. **Authoritative Redis State & Atomic Lua Scripts**
   - No authoritative presence state is stored in Node.js memory.
   - All state mutations (`registerConnection`, `unregisterConnection`, `renewConnectionLease`, `reapExpiredConnections`) execute as single-step atomic Redis Lua scripts:
     - `presence:online_users` (`SET`): Users whose effective published status is `online`.
     - `presence:user:{userId}:connections` (`SET`): Active Socket.IO connection IDs per user.
     - `presence:connection:user` (`HASH`): Reverse lookup from `connectionId -> userId`.
     - `presence:connections:leases` (`ZSET`): Connection expiration timestamps (`score = expiresAtMs`).
     - `presence:events:recent` (`LIST`): Bounded recent status transitions for `/liveserver/overview`.
     - `presence:state_changed` (`PUBSUB`): Cross-instance real-time dashboard notifications.
   - Supports multiple simultaneous tabs/connections per user and horizontal scaling across multiple LiveService instances without duplicate `online`/`offline` transitions.

2. **Lease Renewal & Crash Recovery**
   - Each active WebSocket connection receives a Redis lease (`PRESENCE_LEASE_TTL_MS`, default `15000ms`), renewed every `PRESENCE_HEARTBEAT_INTERVAL_MS` (default `5000ms`).
   - Rather than relying on lossy Redis keyspace notifications, `PresenceReconciliationService` runs an atomic `ZRANGEBYSCORE`-based Lua sweep every `PRESENCE_RECONCILE_INTERVAL_MS` (default `3000ms`) and immediately on startup.
   - If a Node.js instance crashes (`SIGKILL`), stale connection leases expire and are reaped atomically, transitioning users with zero remaining connections to `offline` and publishing `presence.updated`.

3. **RabbitMQ Publishing & Delivery Guarantees / Limitations**
   - Publishes persistent JSON messages (`deliveryMode: 2`) using publisher confirms (`ConfirmChannel`) to durable `topic` exchange `live.events` with routing key `presence.updated`:
     ```json
     {
       "event_id": "550e8400-e29b-41d4-a716-446655440000",
       "type": "presence.updated",
       "user_id": "123",
       "status": "online",
       "occurred_at": "2026-11-13T15:00:00.000Z"
     }
     ```
   - **Non-blocking & Resilient**: Presence registration/removal in Redis and WebSocket connections remain fully operational during temporary RabbitMQ outages. `MonolithPresencePublisher` buffers transitions in a bounded FIFO retry queue (`RABBITMQ_MAX_BUFFER_SIZE`, default `5000`) with exponential backoff (`RABBITMQ_PUBLISH_MAX_RETRIES`, default `5`) and flushes immediately when `AmqplibRabbitMqPublisher` reconnects.
   - **Delivery Limitations**:
     1. *Prolonged RabbitMQ unavailability*: Once `RABBITMQ_PUBLISH_MAX_RETRIES` is exhausted (or if `RABBITMQ_MAX_BUFFER_SIZE` overflows during an extended broker outage), unconfirmed events are logged at `ERROR` level with full metadata (`event_id`, `user_id`, `status`, `occurred_at`) and dropped to protect service memory and latency.
     2. *Process crash with unconfirmed in-memory events*: Because presence lives in Redis rather than PostgreSQL, events queued in process memory at the exact instant of an ungraceful `SIGKILL` (before broker confirm) may not be delivered (`at-most-once` across hard process crashes for in-flight messages, `at-least-once` across transient network drops while the process stays alive). If strict crash-proof delivery is required in the future, Lua scripts can append transition events to a Redis Stream outbox in the same atomic transaction.

4. **Environment Isolation**
   - Simulated handshake authentication (`auth.userId` / `query.userId`) and manual testing routes (`GET /liveserver/overview`, `GET /liveserver/client/:id`, Socket.IO `/dashboard`) are enabled **only** when `NODE_ENV !== 'production'` and `MANUAL_TEST_MODE=true`.
   - When `NODE_ENV=production`, simulated connections and testing endpoints are forcibly disabled regardless of `MANUAL_TEST_MODE`.

---

## 2. Running via `digicup-bootstrap` (Recommended)

Docker configuration lives in `../digicup-bootstrap/projects/digicup-online-relay/`:

- **Start the full Digicup stack**:
  ```bash
  cd ../digicup-bootstrap
  make start
  ```
- **Or start only `digicup-online-relay` + required infra (`nginx`, `redis`, `rabbitmq` — Postgres skipped by default)**:
  ```bash
  cd ../digicup-bootstrap
  ./scripts/_utils/sync.sh all < /dev/null
  cd projects/digicup-online-relay
  docker compose up -d
  ```
- **Start `digicup-online-relay` with PostgreSQL enabled** (either via CLI overlay or by uncommenting `COMPOSE_FILE` and setting `DATABASE_ENABLED=true` in `projects/digicup-online-relay/.env`):
  ```bash
  cd ../digicup-bootstrap/projects/digicup-online-relay
  docker compose -f docker-compose.yml -f docker-compose.db.yml up -d
  ```
- **Open a container shell from this repo** (synced by bootstrap):
  ```bash
  ./shell
  ```
- **Gateway URLs (`NGINX_SERVER_NAME=digicup.local`)**:
  - Health: `http://digicup.local/liveserver/health`
  - Overview Dashboard: `http://digicup.local/liveserver/overview`
  - Simulated Client: `http://digicup.local/liveserver/client/123`
  - Socket.IO: `ws://digicup.local/socket.io/`
  - RabbitMQ Management UI: `http://127.0.0.1:15672` (`digicup` / `digicup`)

### Running Direct on Host (Standalone Dev)

With shared infra (`digicup_postgres`, `digicup_rabbitmq`, and Redis) running:

```bash
cp .env.example .env
npm install
npm run dev
```

---

## 3. Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `NODE_ENV` | `development` | `development`, `test`, or `production` |
| `PORT` | `3000` | HTTP & WebSocket server port |
| `REDIS_URL` | `redis://localhost:6379` (`redis://digicup_redis:6379` in Docker) | Redis connection URL |
| `RABBITMQ_URL` | `amqp://digicup:digicup@localhost:5672` | RabbitMQ AMQP connection URL |
| `RABBITMQ_EXCHANGE` | `live.events` | Durable topic exchange name |
| `DATABASE_ENABLED` | `false` | Enables PostgreSQL + Drizzle connection pool and health check when `true` |
| `DATABASE_URL` | *(optional unless `DATABASE_ENABLED=true`)* | PostgreSQL URL for Drizzle foundation |
| `MANUAL_TEST_MODE` | `true` (dev/test) | Enables `/liveserver/overview`, `/liveserver/client/:id`, and simulated handshake auth (ignored in `production`) |
| `PRESENCE_LEASE_TTL_MS` | `15000` | Connection lease TTL in Redis (ms) |
| `PRESENCE_HEARTBEAT_INTERVAL_MS` | `5000` | Server-side lease renewal interval per active socket (ms) |
| `PRESENCE_RECONCILE_INTERVAL_MS` | `3000` | Periodic expired-lease sweep interval (ms) |

---

## 4. Automated Testing

Run the Vitest unit and integration suite inside the container (`./shell` -> `npm test`) or on the host:

```bash
npm test
npm run typecheck
npm run build
```

---

## 5. Manual Testing Walkthrough

1. Open **`http://digicup.local/liveserver/overview`** (or `http://localhost:3000/liveserver/overview` when running locally) — observe `0` online users, `0` active connections, and live stream connected. Notice the dashboard itself is not counted as an online user.
2. Open **`http://digicup.local/liveserver/client/123`** in a new tab — the client automatically connects via Socket.IO.
3. Verify user `123` immediately appears online on `/liveserver/overview` with `1` active connection.
4. Verify RabbitMQ exchange `live.events` receives `presence.updated` with `"user_id": "123"` and `"status": "online"`.
5. Open a second tab at **`http://digicup.local/liveserver/client/123`** — verify connection count increases to `2` without another `online` event.
6. Open **`http://digicup.local/liveserver/client/456`** — verify both `123` and `456` appear online.
7. Close one tab for user `123` — verify user `123` remains `online` (`1` connection).
8. Close the remaining tab for user `123` — verify user `123` transitions `offline` and publishes an `offline` event.
9. Terminate the `digicup-online-relay` process abruptly, restart it, and verify stale connections expire and publish the recovered `offline` state.
