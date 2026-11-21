import { Inject, Injectable, Logger } from '@nestjs/common';
import {
  REDIS_CLIENT,
  RedisClientPort,
} from '../../../../infrastructure/redis/redis-client.interface';
import {
  OnlineUserSummary,
  PresenceSnapshot,
  PresenceStatus,
  RecentPresenceEventRecord,
  UserPresence,
} from '../../domain/entities/user-presence.entity';
import {
  ExpiredSweepResult,
  PresenceRepository,
  PresenceStatusTransitionMessage,
  RegisterConnectionParams,
  RegisterConnectionResult,
  RenewLeaseParams,
  UnregisterConnectionParams,
  UnregisterConnectionResult,
} from '../../domain/repositories/presence.repository.interface';
import {
  GET_PRESENCE_SNAPSHOT_LUA,
  GET_USER_PRESENCE_LUA,
  GET_USERS_PRESENCE_STATUSES_LUA,
  PRESENCE_REDIS_KEYS,
  REAP_EXPIRED_CONNECTIONS_LUA,
  REGISTER_CONNECTION_LUA,
  RENEW_LEASE_LUA,
  UNREGISTER_CONNECTION_LUA,
} from './redis-presence.scripts';

@Injectable()
export class RedisPresenceRepository implements PresenceRepository {
  private readonly logger = new Logger(RedisPresenceRepository.name);

  public constructor(
    @Inject(REDIS_CLIENT) private readonly redis: RedisClientPort,
  ) {}

  public async registerConnection(
    params: RegisterConnectionParams,
  ): Promise<RegisterConnectionResult> {
    const nowMs = params.nowMs ?? Date.now();
    const expiresAtMs = nowMs + params.leaseTtlMs;

    const [statusChangedRaw, activeCountRaw] = await this.redis.evalScript<
      [number, number]
    >(
      REGISTER_CONNECTION_LUA,
      [
        PRESENCE_REDIS_KEYS.onlineUsers,
        PRESENCE_REDIS_KEYS.connectionToUser,
        PRESENCE_REDIS_KEYS.connectionLeases,
      ],
      [
        params.userId,
        params.connectionId,
        nowMs,
        expiresAtMs,
        PRESENCE_REDIS_KEYS.userConnectionsPrefix,
        PRESENCE_REDIS_KEYS.userConnectionsSuffix,
      ],
    );

    return {
      userId: params.userId,
      status: 'online',
      statusChanged: Number(statusChangedRaw) === 1,
      activeConnectionCount: Number(activeCountRaw),
    };
  }

  public async unregisterConnection(
    params: UnregisterConnectionParams,
  ): Promise<UnregisterConnectionResult> {
    const nowMs = params.nowMs ?? Date.now();

    const [foundRaw, userIdRaw, statusChangedRaw, activeCountRaw] =
      await this.redis.evalScript<[number, string, number, number]>(
        UNREGISTER_CONNECTION_LUA,
        [
          PRESENCE_REDIS_KEYS.onlineUsers,
          PRESENCE_REDIS_KEYS.connectionToUser,
          PRESENCE_REDIS_KEYS.connectionLeases,
        ],
        [
          params.connectionId,
          nowMs,
          PRESENCE_REDIS_KEYS.userConnectionsPrefix,
          PRESENCE_REDIS_KEYS.userConnectionsSuffix,
        ],
      );

    const found = Number(foundRaw) === 1;
    if (!found) {
      return {
        found: false,
        userId: null,
        status: 'offline',
        statusChanged: false,
        activeConnectionCount: 0,
      };
    }

    const activeConnectionCount = Number(activeCountRaw);
    const status = activeConnectionCount > 0 ? 'online' : 'offline';

    return {
      found: true,
      userId: userIdRaw,
      status,
      statusChanged: Number(statusChangedRaw) === 1,
      activeConnectionCount,
    };
  }

  public async renewConnectionLease(params: RenewLeaseParams): Promise<boolean> {
    const nowMs = params.nowMs ?? Date.now();
    const expiresAtMs = nowMs + params.leaseTtlMs;

    const renewedRaw = await this.redis.evalScript<number>(
      RENEW_LEASE_LUA,
      [
        PRESENCE_REDIS_KEYS.connectionToUser,
        PRESENCE_REDIS_KEYS.connectionLeases,
      ],
      [params.connectionId, expiresAtMs],
    );

    return Number(renewedRaw) === 1;
  }

  public async reapExpiredConnections(
    nowMs: number = Date.now(),
    batchSize = 200,
  ): Promise<ExpiredSweepResult> {
    const [reapedCountRaw, offlineUserIdsRaw] = await this.redis.evalScript<
      [number, string[]]
    >(
      REAP_EXPIRED_CONNECTIONS_LUA,
      [
        PRESENCE_REDIS_KEYS.onlineUsers,
        PRESENCE_REDIS_KEYS.connectionToUser,
        PRESENCE_REDIS_KEYS.connectionLeases,
      ],
      [
        nowMs,
        batchSize,
        PRESENCE_REDIS_KEYS.userConnectionsPrefix,
        PRESENCE_REDIS_KEYS.userConnectionsSuffix,
      ],
    );

    return {
      reapedConnectionCount: Number(reapedCountRaw),
      offlineUserIds: Array.isArray(offlineUserIdsRaw) ? offlineUserIdsRaw : [],
    };
  }

  public async getUserPresence(userId: string): Promise<UserPresence> {
    const [isOnlineRaw, countRaw, connectionIdsRaw] =
      await this.redis.evalScript<[number, number, string[]]>(
        GET_USER_PRESENCE_LUA,
        [
          PRESENCE_REDIS_KEYS.onlineUsers,
          PRESENCE_REDIS_KEYS.userConnections(userId),
        ],
        [userId],
      );

    const isOnline = Number(isOnlineRaw) === 1 && Number(countRaw) > 0;
    if (!isOnline) {
      return UserPresence.offline(userId);
    }

    return new UserPresence(
      userId,
      'online',
      Number(countRaw),
      Array.isArray(connectionIdsRaw) ? connectionIdsRaw : [],
    );
  }

  public async getUsersPresenceStatuses(
    userIds: readonly string[],
  ): Promise<Record<string, PresenceStatus>> {
    const statuses: Record<string, PresenceStatus> = {};
    if (userIds.length === 0) {
      return statuses;
    }

    const flags = await this.redis.evalScript<number[]>(
      GET_USERS_PRESENCE_STATUSES_LUA,
      [PRESENCE_REDIS_KEYS.onlineUsers],
      [...userIds],
    );

    for (let i = 0; i < userIds.length; i += 1) {
      const userId = userIds[i];
      if (userId !== undefined) {
        statuses[userId] = Number(flags?.[i]) === 1 ? 'online' : 'offline';
      }
    }

    return statuses;
  }

  public async getPresenceSnapshot(
    recentEventsLimit = 30,
  ): Promise<PresenceSnapshot> {
    const [[totalOnlineRaw, totalConnsRaw, rawUsers], rawEvents] =
      await Promise.all([
        this.redis.evalScript<
          [number, number, Array<[string, number, string[]]>]
        >(
          GET_PRESENCE_SNAPSHOT_LUA,
          [PRESENCE_REDIS_KEYS.onlineUsers],
          [
            PRESENCE_REDIS_KEYS.userConnectionsPrefix,
            PRESENCE_REDIS_KEYS.userConnectionsSuffix,
          ],
        ),
        this.redis.lrange(
          PRESENCE_REDIS_KEYS.recentEvents,
          0,
          Math.max(0, recentEventsLimit - 1),
        ),
      ]);

    const onlineUsers: OnlineUserSummary[] = (rawUsers ?? []).map(
      ([userId, count, connIds]) => ({
        userId,
        connectionCount: Number(count),
        connectionIds: Array.isArray(connIds) ? connIds : [],
      }),
    );

    const recentEvents: RecentPresenceEventRecord[] = [];
    for (const item of rawEvents) {
      try {
        const parsed = JSON.parse(item) as RecentPresenceEventRecord;
        if (parsed && typeof parsed.userId === 'string') {
          recentEvents.push(parsed);
        }
      } catch {
        this.logger.warn('Ignoring malformed presence event entry in Redis');
      }
    }

    return {
      totalOnlineUsers: Number(totalOnlineRaw),
      totalActiveConnections: Number(totalConnsRaw),
      onlineUsers,
      recentEvents,
      capturedAt: new Date().toISOString(),
    };
  }

  public async recordRecentStatusEvent(
    event: RecentPresenceEventRecord,
    maxEvents = 50,
  ): Promise<void> {
    await this.redis.lpushAndTrim(
      PRESENCE_REDIS_KEYS.recentEvents,
      JSON.stringify(event),
      maxEvents,
    );
  }

  public async notifyStateChanged(originInstanceId: string): Promise<void> {
    try {
      await this.redis.publishMessage(
        PRESENCE_REDIS_KEYS.stateChangedChannel,
        originInstanceId,
      );
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger.warn(`Failed to publish Redis state notification: ${msg}`);
    }
  }

  public async subscribeStateChanged(
    listener: (originInstanceId: string) => void,
  ): Promise<() => Promise<void>> {
    return this.redis.subscribeChannel(
      PRESENCE_REDIS_KEYS.stateChangedChannel,
      (_channel, message) => listener(message),
    );
  }

  public async publishStatusTransition(
    message: PresenceStatusTransitionMessage,
  ): Promise<void> {
    try {
      await this.redis.publishMessage(
        PRESENCE_REDIS_KEYS.statusUpdatedChannel,
        JSON.stringify(message),
      );
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger.warn(
        `Failed to publish Redis status transition notification: ${msg}`,
      );
    }
  }

  public async subscribeStatusTransitions(
    listener: (message: PresenceStatusTransitionMessage) => void,
  ): Promise<() => Promise<void>> {
    return this.redis.subscribeChannel(
      PRESENCE_REDIS_KEYS.statusUpdatedChannel,
      (_channel, rawMessage) => {
        try {
          const parsed = JSON.parse(
            rawMessage,
          ) as Partial<PresenceStatusTransitionMessage>;
          if (
            typeof parsed.originInstanceId === 'string' &&
            typeof parsed.userId === 'string' &&
            (parsed.status === 'online' || parsed.status === 'offline') &&
            typeof parsed.occurredAt === 'string'
          ) {
            listener({
              originInstanceId: parsed.originInstanceId,
              userId: parsed.userId,
              status: parsed.status,
              occurredAt: parsed.occurredAt,
            });
          }
        } catch {
          this.logger.warn(
            'Ignoring malformed status transition message from Redis pub/sub',
          );
        }
      },
    );
  }
}
