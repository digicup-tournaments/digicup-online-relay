import 'reflect-metadata';
import { spawn, ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { createServer } from 'node:net';
import { resolve } from 'node:path';
import { NestFactory } from '@nestjs/core';
import { NestExpressApplication } from '@nestjs/platform-express';
import * as amqp from 'amqplib';
import { io as createSocketClient, Socket as ClientSocket } from 'socket.io-client';
import request from 'supertest';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { AppModule } from '../../src/app.module';
import { AppConfig, loadAppConfig } from '../../src/infrastructure/config/env.config';
import { AmqplibRabbitMqPublisher } from '../../src/infrastructure/rabbitmq/rabbitmq.module';
import { IoRedisClient } from '../../src/infrastructure/redis/redis.module';
import { SocketIoAdapter } from '../../src/infrastructure/websocket/socket-io.adapter';
import {
  PRESENCE_UPDATED_ROUTING_KEY,
  PresenceUpdatedContract,
  PresenceUpdatedContractSchema,
} from '../../src/integrations/monolith/contracts/presence-updated.contract';
import { MonolithPresencePublisher } from '../../src/integrations/monolith/publishers/monolith-presence.publisher';
import { PresenceService } from '../../src/modules/presence/application/services/presence.service';
import { PresenceSnapshot } from '../../src/modules/presence/domain/entities/user-presence.entity';

interface ConsumedBrokerMessage {
  readonly payload: PresenceUpdatedContract;
  readonly deliveryMode: number | undefined;
  readonly routingKey: string;
}

interface TestHarness {
  readonly app: NestExpressApplication;
  readonly baseUrl: string;
  readonly presenceService: PresenceService;
  readonly monolithPublisher: MonolithPresencePublisher;
  readonly rabbitPublisher: AmqplibRabbitMqPublisher;
  readonly redisClient: IoRedisClient;
}

function delay(ms: number): Promise<void> {
  return new Promise((resolvePromise) => setTimeout(resolvePromise, ms));
}

function getFreePort(): Promise<number> {
  return new Promise((resolvePort, reject) => {
    const srv = createServer();
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      const port = typeof addr === 'object' && addr ? addr.port : 0;
      srv.close((err) => (err ? reject(err) : resolvePort(port)));
    });
    srv.on('error', reject);
  });
}

async function waitForCondition(
  predicate: () => Promise<boolean> | boolean,
  timeoutMs = 5_000,
  intervalMs = 30,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) {
      return;
    }
    await delay(intervalMs);
  }
  throw new Error(`Condition not met within ${timeoutMs}ms`);
}

async function startLiveServiceInstance(
  overrides: Partial<AppConfig>,
): Promise<TestHarness> {
  const app = await NestFactory.create<NestExpressApplication>(
    AppModule.register({
      nodeEnv: 'test',
      port: 0,
      ...overrides,
    }),
    { logger: false },
  );

  app.useWebSocketAdapter(new SocketIoAdapter(app));
  await app.listen(0, '127.0.0.1');

  const address = app.getHttpServer().address();
  const port = typeof address === 'object' && address ? address.port : 0;

  return {
    app,
    baseUrl: `http://127.0.0.1:${port}`,
    presenceService: app.get(PresenceService),
    monolithPublisher: app.get(MonolithPresencePublisher),
    rabbitPublisher: app.get(AmqplibRabbitMqPublisher),
    redisClient: app.get(IoRedisClient),
  };
}

function connectClientSocket(
  baseUrl: string,
  userId?: string,
  namespace = '/',
): Promise<ClientSocket> {
  return new Promise((resolve, reject) => {
    const socket = createSocketClient(`${baseUrl}${namespace}`, {
      auth: userId !== undefined ? { userId } : {},
      transports: ['websocket'],
      reconnection: false,
      forceNew: true,
    });

    socket.once('connect', () => resolve(socket));
    socket.once('connect_error', (err) => {
      socket.close();
      reject(err);
    });
  });
}

describe('LiveService End-to-End Integration (Socket.IO + Redis + RabbitMQ)', () => {
  const baseConfig = loadAppConfig({ ...process.env, NODE_ENV: 'test' });
  let amqpConn: amqp.ChannelModel;
  let amqpChannel: amqp.Channel;
  const activeSockets: ClientSocket[] = [];
  const activeApps: NestExpressApplication[] = [];

  async function flushPresenceRedis(redis: IoRedisClient): Promise<void> {
    const raw = redis.getRawClient();
    const keys = await raw.keys('presence:*');
    if (keys.length > 0) {
      await raw.del(...keys);
    }
  }

  async function bindTestConsumer(exchange: string): Promise<{
    messages: ConsumedBrokerMessage[];
    cleanup: () => Promise<void>;
  }> {
    await amqpChannel.assertExchange(exchange, 'topic', { durable: true });
    const q = await amqpChannel.assertQueue('', {
      exclusive: true,
      autoDelete: true,
    });
    await amqpChannel.bindQueue(q.queue, exchange, PRESENCE_UPDATED_ROUTING_KEY);

    const messages: ConsumedBrokerMessage[] = [];
    const { consumerTag } = await amqpChannel.consume(
      q.queue,
      (msg) => {
        if (!msg) return;
        const parsed = PresenceUpdatedContractSchema.parse(
          JSON.parse(msg.content.toString('utf8')),
        );
        messages.push({
          payload: parsed,
          deliveryMode: msg.properties.deliveryMode,
          routingKey: msg.fields.routingKey,
        });
        amqpChannel.ack(msg);
      },
      { noAck: false },
    );

    return {
      messages,
      cleanup: async () => {
        await amqpChannel.cancel(consumerTag).catch(() => undefined);
        await amqpChannel.deleteQueue(q.queue).catch(() => undefined);
        await amqpChannel.deleteExchange(exchange).catch(() => undefined);
      },
    };
  }

  beforeAll(async () => {
    amqpConn = await amqp.connect(baseConfig.rabbitmqUrl);
    amqpChannel = await amqpConn.createChannel();
  });

  beforeEach(async () => {
    const cleanupRedis = new IoRedisClient(baseConfig);
    await flushPresenceRedis(cleanupRedis);
    await cleanupRedis.onModuleDestroy();
  });

  afterEach(async () => {
    for (const sock of activeSockets.splice(0)) {
      if (sock.connected) {
        sock.disconnect();
      }
      sock.close();
    }
    for (const app of activeApps.splice(0)) {
      await app.close();
    }
  });

  afterAll(async () => {
    await amqpChannel?.close().catch(() => undefined);
    await amqpConn?.close().catch(() => undefined);
  });

  it('tracks multi-tab connections, suppresses duplicate online events, and publishes persistent online/offline transitions', async () => {
    const exchange = `live.events.test.${randomUUID()}`;
    const consumer = await bindTestConsumer(exchange);

    try {
      const harness = await startLiveServiceInstance({
        rabbitmqExchange: exchange,
        manualTestMode: true,
        simulatedIdentityEnabled: true,
      });
      activeApps.push(harness.app);
      await waitForCondition(() => harness.rabbitPublisher.isConnected());

      // 1. First connection for user 123 -> becomes online + emits 1 online event
      const tab1 = await connectClientSocket(harness.baseUrl, '123');
      activeSockets.push(tab1);

      await harness.monolithPublisher.waitForIdle();
      await waitForCondition(() => consumer.messages.length === 1);

      expect(consumer.messages[0]?.deliveryMode).toBe(2);
      expect(consumer.messages[0]?.routingKey).toBe('presence.updated');
      expect(consumer.messages[0]?.payload).toMatchObject({
        type: 'presence.updated',
        user_id: '123',
        status: 'online',
      });

      let presence = await harness.presenceService.getUserPresence('123');
      expect(presence.status).toBe('online');
      expect(presence.connectionCount).toBe(1);

      // 2. Second tab for user 123 -> count becomes 2, NO duplicate online event
      const tab2 = await connectClientSocket(harness.baseUrl, '123');
      activeSockets.push(tab2);

      await waitForCondition(async () => {
        const p = await harness.presenceService.getUserPresence('123');
        return p.connectionCount === 2;
      });
      await delay(120);
      expect(consumer.messages).toHaveLength(1);

      // 3. Disconnect 1st tab -> stays online with count 1, NO offline event
      tab1.disconnect();
      await waitForCondition(async () => {
        const p = await harness.presenceService.getUserPresence('123');
        return p.connectionCount === 1;
      });
      presence = await harness.presenceService.getUserPresence('123');
      expect(presence.status).toBe('online');
      await delay(120);
      expect(consumer.messages).toHaveLength(1);

      // 4. Disconnect final tab -> transitions offline + emits offline event
      tab2.disconnect();
      await waitForCondition(() => consumer.messages.length === 2);

      expect(consumer.messages[1]?.deliveryMode).toBe(2);
      expect(consumer.messages[1]?.payload).toMatchObject({
        type: 'presence.updated',
        user_id: '123',
        status: 'offline',
      });

      presence = await harness.presenceService.getUserPresence('123');
      expect(presence.status).toBe('offline');
      expect(presence.connectionCount).toBe(0);
    } finally {
      await consumer.cleanup();
    }
  });

  it('handles browser refresh and Socket.IO reconnections cleanly', async () => {
    const exchange = `live.events.test.${randomUUID()}`;
    const consumer = await bindTestConsumer(exchange);

    try {
      const harness = await startLiveServiceInstance({
        rabbitmqExchange: exchange,
        manualTestMode: true,
        simulatedIdentityEnabled: true,
      });
      activeApps.push(harness.app);
      await waitForCondition(() => harness.rabbitPublisher.isConnected());

      const firstLoad = await connectClientSocket(harness.baseUrl, '789');
      activeSockets.push(firstLoad);
      await waitForCondition(() => consumer.messages.length === 1);

      // Simulate browser refresh: old socket disconnects, new socket connects immediately
      firstLoad.disconnect();
      const refreshedLoad = await connectClientSocket(harness.baseUrl, '789');
      activeSockets.push(refreshedLoad);

      await waitForCondition(async () => {
        const p = await harness.presenceService.getUserPresence('789');
        return (
          p.status === 'online' &&
          p.connectionCount === 1 &&
          p.connectionIds[0] === refreshedLoad.id
        );
      });

      const finalPresence = await harness.presenceService.getUserPresence('789');
      expect(finalPresence.status).toBe('online');
      expect(finalPresence.connectionCount).toBe(1);
    } finally {
      await consumer.cleanup();
    }
  });

  it('renews active leases via heartbeat and recovers from unexpected process termination', async () => {
    const exchange = `live.events.test.${randomUUID()}`;
    const consumer = await bindTestConsumer(exchange);

    try {
      // Start Instance #1 with short lease TTL (450ms) and fast heartbeat (120ms)
      const instance1 = await startLiveServiceInstance({
        rabbitmqExchange: exchange,
        presenceLeaseTtlMs: 450,
        presenceHeartbeatIntervalMs: 120,
        presenceReconcileIntervalMs: 120,
        manualTestMode: true,
        simulatedIdentityEnabled: true,
      });
      activeApps.push(instance1.app);
      await waitForCondition(() => instance1.rabbitPublisher.isConnected());

      const aliveClient = await connectClientSocket(instance1.baseUrl, 'alive-user');
      activeSockets.push(aliveClient);

      // Simulate an orphaned connection left in Redis by a crashed Node.js process (no heartbeats, no disconnect)
      await instance1.presenceService.connectUser({
        userId: 'crashed-user',
        connectionId: 'orphaned-socket-from-sigkill',
      });

      await waitForCondition(() => consumer.messages.length === 2);

      // Wait longer than initial lease TTL (700ms > 450ms):
      // - aliveClient should remain online thanks to heartbeat renewals
      // - crashed-user's lease expires and is reaped by reconciliation on a second LiveService instance
      const instance2 = await startLiveServiceInstance({
        rabbitmqExchange: exchange,
        presenceLeaseTtlMs: 450,
        presenceHeartbeatIntervalMs: 120,
        presenceReconcileIntervalMs: 100,
        manualTestMode: true,
        simulatedIdentityEnabled: true,
      });
      activeApps.push(instance2.app);

      await delay(700);

      await waitForCondition(async () => {
        const crashedPresence =
          await instance2.presenceService.getUserPresence('crashed-user');
        return crashedPresence.status === 'offline';
      });

      const alivePresence =
        await instance2.presenceService.getUserPresence('alive-user');
      expect(alivePresence.status).toBe('online');
      expect(alivePresence.connectionCount).toBe(1);

      await waitForCondition(() =>
        consumer.messages.some(
          (m) =>
            m.payload.user_id === 'crashed-user' &&
            m.payload.status === 'offline',
        ),
      );

      // Ensure alive-user never emitted a false offline transition
      expect(
        consumer.messages.filter(
          (m) =>
            m.payload.user_id === 'alive-user' && m.payload.status === 'offline',
        ),
      ).toHaveLength(0);
    } finally {
      await consumer.cleanup();
    }
  });

  it('keeps WebSocket presence functional during RabbitMQ outage and recovers on RabbitMQ reconnection', async () => {
    const exchange = `live.events.test.${randomUUID()}`;
    const consumer = await bindTestConsumer(exchange);

    try {
      // Part A: Complete RabbitMQ outage (unreachable broker port)
      const outageHarness = await startLiveServiceInstance({
        rabbitmqUrl: 'amqp://guest:guest@127.0.0.1:59999',
        rabbitmqExchange: exchange,
        rabbitmqPublishMaxRetries: 1,
        rabbitmqPublishBaseDelayMs: 50,
        manualTestMode: true,
        simulatedIdentityEnabled: true,
      });
      activeApps.push(outageHarness.app);

      const outageSocket = await connectClientSocket(
        outageHarness.baseUrl,
        'outage-user',
      );
      activeSockets.push(outageSocket);

      const outagePresence =
        await outageHarness.presenceService.getUserPresence('outage-user');
      expect(outagePresence.status).toBe('online');
      expect(outagePresence.connectionCount).toBe(1);

      const healthRes = await request(outageHarness.app.getHttpServer()).get(
        '/health',
      );
      expect(healthRes.status).toBe(200);
      expect(healthRes.body.status).toBe('degraded');
      expect(healthRes.body.dependencies.redis).toBe('up');
      expect(healthRes.body.dependencies.rabbitmq).toBe('down');

      outageSocket.disconnect();
      await waitForCondition(async () => {
        const p =
          await outageHarness.presenceService.getUserPresence('outage-user');
        return p.status === 'offline';
      });

      // Part B: Mid-run RabbitMQ connection drop & automatic reconnection
      const recoverHarness = await startLiveServiceInstance({
        rabbitmqExchange: exchange,
        rabbitmqPublishMaxRetries: 4,
        rabbitmqPublishBaseDelayMs: 80,
        manualTestMode: true,
        simulatedIdentityEnabled: true,
      });
      activeApps.push(recoverHarness.app);
      await waitForCondition(() => recoverHarness.rabbitPublisher.isConnected());

      // Force drop the active RabbitMQ connection, then connect a user immediately
      await recoverHarness.rabbitPublisher.forceDisconnectForTesting();
      expect(recoverHarness.rabbitPublisher.isConnected()).toBe(false);

      const recoverSocket = await connectClientSocket(
        recoverHarness.baseUrl,
        'reconnect-user',
      );
      activeSockets.push(recoverSocket);

      // Publisher reconnects automatically and delivers the queued online event
      await waitForCondition(() =>
        consumer.messages.some(
          (m) =>
            m.payload.user_id === 'reconnect-user' &&
            m.payload.status === 'online',
        ),
      );
      expect(recoverHarness.rabbitPublisher.isConnected()).toBe(true);
    } finally {
      await consumer.cleanup();
    }
  });

  it('serves /liveserver/overview and /liveserver/client/:id in dev/test without counting dashboard sockets as online users, and blocks both in production', async () => {
    const devHarness = await startLiveServiceInstance({
      nodeEnv: 'development',
      manualTestMode: true,
      simulatedIdentityEnabled: true,
    });
    activeApps.push(devHarness.app);

    // Connect a dashboard observer socket to /dashboard
    const snapshots: PresenceSnapshot[] = [];
    const dashboardSocket = createSocketClient(
      `${devHarness.baseUrl}/dashboard`,
      {
        transports: ['websocket'],
        reconnection: false,
        forceNew: true,
      },
    );
    activeSockets.push(dashboardSocket);
    dashboardSocket.on('dashboard:snapshot', (snap: PresenceSnapshot) => {
      snapshots.push(snap);
    });

    await waitForCondition(() => snapshots.length >= 1);
    // Dashboard connection MUST NOT be counted as an online user
    expect(snapshots[0]?.totalOnlineUsers).toBe(0);
    expect(snapshots[0]?.totalActiveConnections).toBe(0);

    // Connect simulated user 456 -> dashboard receives live update automatically
    const client456 = await connectClientSocket(devHarness.baseUrl, '456');
    activeSockets.push(client456);

    await waitForCondition(() =>
      snapshots.some(
        (s) =>
          s.totalOnlineUsers === 1 &&
          s.onlineUsers.some(
            (u) => u.userId === '456' && u.connectionCount === 1,
          ),
      ),
    );

    // Verify HTTP GET /liveserver/overview contains Redis snapshot data and HTML UI
    const serverRes = await request(devHarness.app.getHttpServer()).get(
      '/liveserver/overview',
    );
    expect(serverRes.status).toBe(200);
    expect(serverRes.headers['content-type']).toContain('text/html');
    expect(serverRes.text).toContain('456');

    // Verify HTTP GET /liveserver/client/:id renders client HTML and rejects invalid IDs
    const clientRes = await request(devHarness.app.getHttpServer()).get(
      '/liveserver/client/456',
    );
    expect(clientRes.status).toBe(200);
    expect(clientRes.text).toContain('456');

    const badClientRes = await request(devHarness.app.getHttpServer()).get(
      '/liveserver/client/invalid%20id!',
    );
    expect(badClientRes.status).toBe(400);

    // Old root paths (/server, /client/:id) must return 404
    const oldServerRes = await request(devHarness.app.getHttpServer()).get(
      '/server',
    );
    expect(oldServerRes.status).toBe(404);

    // Missing userId in handshake must be rejected
    await expect(
      connectClientSocket(devHarness.baseUrl, undefined),
    ).rejects.toThrow();

    // Production instance: /liveserver/overview, /liveserver/client/:id, and simulated WebSocket identity MUST all be disabled
    const prodConfig = loadAppConfig({
      ...process.env,
      NODE_ENV: 'production',
      MANUAL_TEST_MODE: 'true',
    });
    const prodHarness = await startLiveServiceInstance(prodConfig);
    activeApps.push(prodHarness.app);

    const prodServerRes = await request(prodHarness.app.getHttpServer()).get(
      '/liveserver/overview',
    );
    expect(prodServerRes.status).toBe(404);

    const prodClientRes = await request(prodHarness.app.getHttpServer()).get(
      '/liveserver/client/123',
    );
    expect(prodClientRes.status).toBe(404);

    await expect(
      connectClientSocket(prodHarness.baseUrl, '123'),
    ).rejects.toThrow(/Simulated authentication is disabled/);

    // Verify healthy status across Redis and RabbitMQ with PostgreSQL disabled by default
    await waitForCondition(() => devHarness.rabbitPublisher.isConnected());
    const healthyRes = await request(devHarness.app.getHttpServer()).get(
      '/liveserver/health',
    );
    expect(healthyRes.status).toBe(200);
    expect(healthyRes.body).toMatchObject({
      status: 'ok',
      dependencies: {
        redis: 'up',
        rabbitmq: 'up',
        postgres: 'disabled',
      },
    });
  });

  it('reports postgres health as degraded when DATABASE_ENABLED=true and Postgres is unreachable', async () => {
    const dbDownHarness = await startLiveServiceInstance({
      databaseEnabled: true,
      databaseUrl: 'postgresql://digicup:digicup@127.0.0.1:59998/digicup',
    });
    activeApps.push(dbDownHarness.app);
    await waitForCondition(() => dbDownHarness.rabbitPublisher.isConnected());

    const healthRes = await request(dbDownHarness.app.getHttpServer()).get(
      '/liveserver/health',
    );
    expect(healthRes.status).toBe(200);
    expect(healthRes.body).toMatchObject({
      status: 'degraded',
      dependencies: {
        redis: 'up',
        rabbitmq: 'up',
        postgres: 'down',
      },
    });
  });

  it('handles concurrent WebSocket bursts and recovers from a real SIGKILL process crash', async () => {
    const exchange = `live.events.test.${randomUUID()}`;
    const consumer = await bindTestConsumer(exchange);
    let crashedChild: ChildProcess | null = null;

    try {
      const port = await getFreePort();
      const mainEntry = resolve(process.cwd(), 'dist/main.js');

      crashedChild = spawn(process.execPath, [mainEntry], {
        env: {
          ...process.env,
          NODE_ENV: 'development',
          PORT: String(port),
          REDIS_URL: baseConfig.redisUrl,
          RABBITMQ_URL: baseConfig.rabbitmqUrl,
          RABBITMQ_EXCHANGE: exchange,
          DATABASE_ENABLED: String(baseConfig.databaseEnabled),
          ...(baseConfig.databaseUrl
            ? { DATABASE_URL: baseConfig.databaseUrl }
            : {}),
          MANUAL_TEST_MODE: 'true',
          PRESENCE_LEASE_TTL_MS: '600',
          PRESENCE_HEARTBEAT_INTERVAL_MS: '150',
          PRESENCE_RECONCILE_INTERVAL_MS: '150',
        },
        stdio: 'ignore',
      });

      const childUrl = `http://127.0.0.1:${port}`;
      await waitForCondition(async () => {
        try {
          const res = await fetch(`${childUrl}/health`);
          if (!res.ok) return false;
          const body = (await res.json()) as {
            dependencies?: { rabbitmq?: string };
          };
          return body.dependencies?.rabbitmq === 'up';
        } catch {
          return false;
        }
      }, 8_000);

      // Connect 8 concurrent WebSockets for user 'burst-999' to the child process
      const burstSockets = await Promise.all(
        Array.from({ length: 8 }, () =>
          connectClientSocket(childUrl, 'burst-999'),
        ),
      );

      await waitForCondition(() => consumer.messages.length === 1);
      expect(consumer.messages[0]?.payload).toMatchObject({
        user_id: 'burst-999',
        status: 'online',
      });

      // Abruptly kill the child Node.js process with SIGKILL (no shutdown hooks can run)
      crashedChild.kill('SIGKILL');
      await new Promise<void>((resolveExit) => {
        crashedChild?.once('exit', () => resolveExit());
      });
      crashedChild = null;

      // Close client handles locally (server already dead, so server received no disconnect packets)
      for (const s of burstSockets) {
        s.close();
      }

      // Start replacement LiveService instance and verify stale Redis leases are reconciled
      const restarted = await startLiveServiceInstance({
        rabbitmqExchange: exchange,
        presenceLeaseTtlMs: 600,
        presenceHeartbeatIntervalMs: 150,
        presenceReconcileIntervalMs: 120,
        manualTestMode: true,
        simulatedIdentityEnabled: true,
      });
      activeApps.push(restarted.app);

      await waitForCondition(async () => {
        const snap = await restarted.presenceService.getPresenceSnapshot();
        return snap.totalOnlineUsers === 0 && snap.totalActiveConnections === 0;
      }, 5_000);

      await waitForCondition(() =>
        consumer.messages.some(
          (m) =>
            m.payload.user_id === 'burst-999' &&
            m.payload.status === 'offline',
        ),
      );

      // Exactly 1 online event and 1 offline event across the entire 8-socket burst + SIGKILL recovery
      const burstEvents = consumer.messages.filter(
        (m) => m.payload.user_id === 'burst-999',
      );
      expect(burstEvents).toHaveLength(2);
      expect(burstEvents.map((e) => e.payload.status)).toEqual([
        'online',
        'offline',
      ]);
    } finally {
      if (crashedChild) {
        crashedChild.kill('SIGKILL');
      }
      await consumer.cleanup();
    }
  });

  it('supports client-side presence:subscribe / presence:unsubscribe with initial statuses and real-time cross-instance presence:updated events', async () => {
    const exchange = `live.events.test.${randomUUID()}`;
    const consumer = await bindTestConsumer(exchange);

    try {
      const instance1 = await startLiveServiceInstance({
        rabbitmqExchange: exchange,
        manualTestMode: true,
        simulatedIdentityEnabled: true,
      });
      const instance2 = await startLiveServiceInstance({
        rabbitmqExchange: exchange,
        manualTestMode: true,
        simulatedIdentityEnabled: true,
      });
      activeApps.push(instance1.app, instance2.app);

      // User 200 is already online on instance2 before watcher subscribes on instance1
      const alreadyOnlineUser = await connectClientSocket(
        instance2.baseUrl,
        '200',
      );
      activeSockets.push(alreadyOnlineUser);
      await waitForCondition(async () => {
        const p = await instance1.presenceService.getUserPresence('200');
        return p.status === 'online';
      });

      // Watcher connects to instance1 and subscribes to users 200 (online) and 300 (offline)
      const watcher = await connectClientSocket(instance1.baseUrl, '100');
      activeSockets.push(watcher);

      const receivedUpdates: Array<{
        userId: string;
        status: 'online' | 'offline';
        occurredAt: string;
      }> = [];
      watcher.on(
        'presence:updated',
        (payload: {
          userId: string;
          status: 'online' | 'offline';
          occurredAt: string;
        }) => {
          receivedUpdates.push(payload);
        },
      );

      const subAck = await new Promise<{
        ok: boolean;
        statuses?: Record<string, 'online' | 'offline'>;
      }>((resolveAck) => {
        watcher.emit(
          'presence:subscribe',
          { userIds: ['200', '300'] },
          (res: {
            ok: boolean;
            statuses?: Record<string, 'online' | 'offline'>;
          }) => resolveAck(res),
        );
      });

      expect(subAck.ok).toBe(true);
      expect(subAck.statuses).toEqual({
        '200': 'online',
        '300': 'offline',
      });

      // User 300 connects on instance2 -> watcher on instance1 receives live online update via Redis pub/sub
      const user300 = await connectClientSocket(instance2.baseUrl, '300');
      activeSockets.push(user300);

      await waitForCondition(() =>
        receivedUpdates.some(
          (u) => u.userId === '300' && u.status === 'online',
        ),
      );

      // User 200 disconnects on instance2 -> watcher on instance1 receives live offline update
      alreadyOnlineUser.disconnect();
      await waitForCondition(() =>
        receivedUpdates.some(
          (u) => u.userId === '200' && u.status === 'offline',
        ),
      );

      // Unsubscribe from user 300 -> no further updates received when 300 disconnects
      const unsubAck = await new Promise<{ ok: boolean }>((resolveAck) => {
        watcher.emit(
          'presence:unsubscribe',
          { userIds: ['300'] },
          (res: { ok: boolean }) => resolveAck(res),
        );
      });
      expect(unsubAck.ok).toBe(true);

      const countBeforeDisconnect = receivedUpdates.length;
      user300.disconnect();
      await waitForCondition(async () => {
        const p = await instance1.presenceService.getUserPresence('300');
        return p.status === 'offline';
      });
      await delay(120);
      expect(receivedUpdates).toHaveLength(countBeforeDisconnect);
    } finally {
      await consumer.cleanup();
    }
  });
});
