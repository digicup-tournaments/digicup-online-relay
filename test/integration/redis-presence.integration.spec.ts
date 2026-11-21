import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { loadAppConfig } from '../../src/infrastructure/config/env.config';
import { IoRedisClient } from '../../src/infrastructure/redis/redis.module';
import { PRESENCE_REDIS_KEYS } from '../../src/modules/presence/infrastructure/persistence/redis-presence.scripts';
import { RedisPresenceRepository } from '../../src/modules/presence/infrastructure/persistence/redis-presence.repository';

describe('RedisPresenceRepository (Lua atomicity & consistency)', () => {
  const config = loadAppConfig({ ...process.env, NODE_ENV: 'test' });
  let redisClient: IoRedisClient;
  let repository: RedisPresenceRepository;

  async function clearPresenceKeys(): Promise<void> {
    const raw = redisClient.getRawClient();
    const keys = await raw.keys('presence:*');
    if (keys.length > 0) {
      await raw.del(...keys);
    }
  }

  beforeAll(async () => {
    redisClient = new IoRedisClient(config);
    repository = new RedisPresenceRepository(redisClient);
    expect(await redisClient.ping()).toBe(true);
  });

  beforeEach(async () => {
    await clearPresenceKeys();
  });

  afterAll(async () => {
    await clearPresenceKeys();
    await redisClient.onModuleDestroy();
  });

  it('guarantees exactly one online and one offline transition under high concurrency', async () => {
    const now = Date.now();
    const connectionIds = Array.from({ length: 25 }, (_, i) => `conn-${i + 1}`);

    const connectResults = await Promise.all(
      connectionIds.map((connectionId) =>
        repository.registerConnection({
          userId: 'user-concurrent',
          connectionId,
          leaseTtlMs: 10_000,
          nowMs: now,
        }),
      ),
    );

    const onlineTransitions = connectResults.filter((r) => r.statusChanged);
    expect(onlineTransitions).toHaveLength(1);

    const presenceMid = await repository.getUserPresence('user-concurrent');
    expect(presenceMid.status).toBe('online');
    expect(presenceMid.connectionCount).toBe(25);

    const disconnectResults = await Promise.all(
      connectionIds.map((connectionId) =>
        repository.unregisterConnection({
          connectionId,
          nowMs: now + 50,
        }),
      ),
    );

    const offlineTransitions = disconnectResults.filter((r) => r.statusChanged);
    expect(offlineTransitions).toHaveLength(1);

    const presenceAfter = await repository.getUserPresence('user-concurrent');
    expect(presenceAfter.status).toBe('offline');
    expect(presenceAfter.connectionCount).toBe(0);

    // Verify Redis has zero leftover keys for connection maps, leases, or online users
    const raw = redisClient.getRawClient();
    expect(await raw.scard(PRESENCE_REDIS_KEYS.onlineUsers)).toBe(0);
    expect(await raw.hlen(PRESENCE_REDIS_KEYS.connectionToUser)).toBe(0);
    expect(await raw.zcard(PRESENCE_REDIS_KEYS.connectionLeases)).toBe(0);
    expect(
      await raw.exists(PRESENCE_REDIS_KEYS.userConnections('user-concurrent')),
    ).toBe(0);
  });

  it('reaps expired leases safely across concurrent reconcilers without duplicate offline transitions', async () => {
    const t0 = 1_700_000_000_000;

    // User A has 2 connections: 1 expires, 1 stays alive -> stays online
    await repository.registerConnection({
      userId: 'user-a',
      connectionId: 'a-expired',
      leaseTtlMs: 1_000,
      nowMs: t0,
    });
    await repository.registerConnection({
      userId: 'user-a',
      connectionId: 'a-alive',
      leaseTtlMs: 10_000,
      nowMs: t0,
    });

    // User B has 2 connections: both expire -> transitions offline once
    await repository.registerConnection({
      userId: 'user-b',
      connectionId: 'b-expired-1',
      leaseTtlMs: 1_000,
      nowMs: t0,
    });
    await repository.registerConnection({
      userId: 'user-b',
      connectionId: 'b-expired-2',
      leaseTtlMs: 1_200,
      nowMs: t0,
    });

    // Simulate 5 LiveService instances running reconciliation at the same instant
    const sweepResults = await Promise.all(
      Array.from({ length: 5 }, () =>
        repository.reapExpiredConnections(t0 + 2_000, 100),
      ),
    );

    const allOfflineUsers = sweepResults.flatMap((r) => r.offlineUserIds);
    expect(allOfflineUsers).toEqual(['user-b']);

    const userAPresence = await repository.getUserPresence('user-a');
    expect(userAPresence.status).toBe('online');
    expect(userAPresence.connectionCount).toBe(1);
    expect(userAPresence.connectionIds).toEqual(['a-alive']);

    const userBPresence = await repository.getUserPresence('user-b');
    expect(userBPresence.status).toBe('offline');
    expect(userBPresence.connectionCount).toBe(0);
  });

  it('never resurrects an unregistered connection when a late heartbeat arrives', async () => {
    const now = Date.now();
    await repository.registerConnection({
      userId: '456',
      connectionId: 'sock-race',
      leaseTtlMs: 5_000,
      nowMs: now,
    });

    await repository.unregisterConnection({
      connectionId: 'sock-race',
      nowMs: now + 10,
    });

    const renewed = await repository.renewConnectionLease({
      connectionId: 'sock-race',
      leaseTtlMs: 5_000,
      nowMs: now + 20,
    });

    expect(renewed).toBe(false);
    expect((await repository.getUserPresence('456')).status).toBe('offline');
  });
});
