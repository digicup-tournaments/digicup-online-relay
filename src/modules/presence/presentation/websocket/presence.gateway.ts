import {
  Inject,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import {
  OnGatewayConnection,
  OnGatewayDisconnect,
  OnGatewayInit,
  SubscribeMessage,
  WebSocketGateway,
} from '@nestjs/websockets';
import { Namespace, Server, Socket } from 'socket.io';
import {
  APP_CONFIG,
  AppConfig,
} from '../../../../infrastructure/config/env.config';
import { SimulatedIdentityDisabledError } from '../../../../shared/errors/domain.errors';
import {
  HandshakeUserIdSchema,
  MAX_WATCHED_USERS_PER_SOCKET,
  PresenceSubscriptionPayloadSchema,
} from '../../application/dto/presence.dto';
import {
  PresenceService,
  PresenceStatusTransitionNotification,
} from '../../application/services/presence.service';
import { PresenceStatus } from '../../domain/entities/user-presence.entity';

interface PresenceSocketData {
  userId?: string;
  registrationPromise?: Promise<void>;
  disconnected?: boolean;
  watchedUserIds?: Set<string>;
}

function getPresenceWatchRoom(userId: string): string {
  return `watch:user:${userId}`;
}

@WebSocketGateway({
  cors: {
    origin: true,
    credentials: true,
  },
})
export class PresenceGateway
  implements
    OnModuleInit,
    OnGatewayInit,
    OnGatewayConnection,
    OnGatewayDisconnect,
    OnModuleDestroy
{
  private readonly logger = new Logger(PresenceGateway.name);
  private readonly heartbeatTimers = new Map<string, NodeJS.Timeout>();
  private rootNamespace: Namespace | null = null;
  private unsubscribeStatusTransitions: (() => void) | null = null;

  public constructor(
    @Inject(PresenceService) private readonly presenceService: PresenceService,
    @Inject(APP_CONFIG) private readonly config: AppConfig,
  ) {}

  public onModuleInit(): void {
    this.unsubscribeStatusTransitions = this.presenceService.onStatusTransition(
      (transition: PresenceStatusTransitionNotification) => {
        this.rootNamespace
          ?.to(getPresenceWatchRoom(transition.userId))
          .emit('presence:updated', {
            userId: transition.userId,
            status: transition.status,
            occurredAt: transition.occurredAt,
          });
      },
    );
  }

  public afterInit(server: Server | Namespace): void {
    const rootNamespace: Namespace =
      'of' in server ? server.of('/') : server;
    this.rootNamespace = rootNamespace;

    rootNamespace.use((socket: Socket, next: (err?: Error) => void) => {
      if (!this.config.simulatedIdentityEnabled) {
        next(new SimulatedIdentityDisabledError());
        return;
      }

      const rawCandidate = this.extractRawUserId(socket);
      const parsed = HandshakeUserIdSchema.safeParse(rawCandidate);
      if (!parsed.success) {
        const issue = parsed.error.issues[0]?.message ?? 'Invalid user_id';
        next(new Error(issue));
        return;
      }

      (socket.data as PresenceSocketData).userId = parsed.data;
      next();
    });
  }

  public async handleConnection(client: Socket): Promise<void> {
    const socketData = client.data as PresenceSocketData;
    const userId = socketData.userId;

    if (!userId || !this.config.simulatedIdentityEnabled) {
      client.disconnect(true);
      return;
    }

    const registrationTask = this.registerClientSocket(client, userId);
    socketData.registrationPromise = registrationTask;
    await registrationTask;
  }

  public async handleDisconnect(client: Socket): Promise<void> {
    const socketData = client.data as PresenceSocketData;
    socketData.disconnected = true;
    socketData.watchedUserIds?.clear();
    this.stopHeartbeatTimer(client.id);

    if (socketData.registrationPromise) {
      await socketData.registrationPromise.catch(() => undefined);
    }

    try {
      await this.presenceService.disconnectConnection({
        connectionId: client.id,
      });
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger.error(
        `Failed to unregister disconnected socket ${client.id}: ${msg}`,
      );
    }
  }

  @SubscribeMessage('presence:heartbeat')
  public async handleClientHeartbeat(
    client: Socket,
  ): Promise<{ ok: boolean }> {
    const socketData = client.data as PresenceSocketData;
    if (socketData.disconnected || !socketData.userId) {
      return { ok: false };
    }

    await this.refreshSocketLease(client, socketData.userId);
    return { ok: true };
  }

  @SubscribeMessage('presence:subscribe')
  public async handleSubscribePresence(
    client: Socket,
    payload: unknown,
  ): Promise<{
    ok: boolean;
    statuses?: Record<string, PresenceStatus>;
    error?: string;
  }> {
    const socketData = client.data as PresenceSocketData;
    if (socketData.disconnected || !socketData.userId) {
      return { ok: false, error: 'Socket is not authenticated' };
    }

    const parsed = PresenceSubscriptionPayloadSchema.safeParse(payload);
    if (!parsed.success) {
      const issue =
        parsed.error.issues[0]?.message ?? 'Invalid subscription payload';
      return { ok: false, error: issue };
    }

    const watched =
      socketData.watchedUserIds ?? (socketData.watchedUserIds = new Set());
    const userIds = parsed.data.userIds;

    let newCount = 0;
    for (const id of userIds) {
      if (!watched.has(id)) {
        newCount += 1;
      }
    }

    if (watched.size + newCount > MAX_WATCHED_USERS_PER_SOCKET) {
      return {
        ok: false,
        error: `Cannot watch more than ${MAX_WATCHED_USERS_PER_SOCKET} users per connection`,
      };
    }

    for (const id of userIds) {
      if (!watched.has(id)) {
        watched.add(id);
        await client.join(getPresenceWatchRoom(id));
      }
    }

    try {
      const statuses =
        await this.presenceService.getUsersPresenceStatuses(userIds);
      return { ok: true, statuses };
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger.warn(
        `Failed to fetch initial presence statuses for socket ${client.id}: ${msg}`,
      );
      return { ok: true, statuses: {} };
    }
  }

  @SubscribeMessage('presence:unsubscribe')
  public async handleUnsubscribePresence(
    client: Socket,
    payload: unknown,
  ): Promise<{ ok: boolean; error?: string }> {
    const socketData = client.data as PresenceSocketData;
    if (socketData.disconnected || !socketData.userId) {
      return { ok: false, error: 'Socket is not authenticated' };
    }

    const parsed = PresenceSubscriptionPayloadSchema.safeParse(payload);
    if (!parsed.success) {
      const issue =
        parsed.error.issues[0]?.message ?? 'Invalid unsubscription payload';
      return { ok: false, error: issue };
    }

    const watched = socketData.watchedUserIds;
    if (watched) {
      for (const id of parsed.data.userIds) {
        if (watched.delete(id)) {
          await client.leave(getPresenceWatchRoom(id));
        }
      }
    }

    return { ok: true };
  }

  public onModuleDestroy(): void {
    if (this.unsubscribeStatusTransitions) {
      this.unsubscribeStatusTransitions();
      this.unsubscribeStatusTransitions = null;
    }
    for (const timer of this.heartbeatTimers.values()) {
      clearInterval(timer);
    }
    this.heartbeatTimers.clear();
  }

  private async registerClientSocket(
    client: Socket,
    userId: string,
  ): Promise<void> {
    const socketData = client.data as PresenceSocketData;
    try {
      const result = await this.presenceService.connectUser({
        userId,
        connectionId: client.id,
      });

      if (client.disconnected || socketData.disconnected) {
        await this.presenceService.disconnectConnection({
          connectionId: client.id,
        });
        return;
      }

      this.startHeartbeatTimer(client, userId);

      client.emit('presence:connected', {
        userId: result.userId,
        socketId: client.id,
        status: result.status,
        activeConnections: result.activeConnectionCount,
      });
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger.error(
        `Failed to register presence for user ${userId} (socket ${client.id}): ${msg}`,
      );
      client.disconnect(true);
    }
  }

  private startHeartbeatTimer(client: Socket, userId: string): void {
    this.stopHeartbeatTimer(client.id);

    const timer = setInterval(() => {
      void this.refreshSocketLease(client, userId);
    }, this.config.presenceHeartbeatIntervalMs);
    timer.unref();

    this.heartbeatTimers.set(client.id, timer);
  }

  private stopHeartbeatTimer(socketId: string): void {
    const existing = this.heartbeatTimers.get(socketId);
    if (existing) {
      clearInterval(existing);
      this.heartbeatTimers.delete(socketId);
    }
  }

  private async refreshSocketLease(
    client: Socket,
    userId: string,
  ): Promise<void> {
    const socketData = client.data as PresenceSocketData;
    if (client.disconnected || socketData.disconnected) {
      this.stopHeartbeatTimer(client.id);
      return;
    }

    try {
      const renewed = await this.presenceService.renewHeartbeat({
        connectionId: client.id,
      });

      if (!renewed && client.connected && !socketData.disconnected) {
        await this.presenceService.connectUser({
          userId,
          connectionId: client.id,
        });

        if (client.disconnected || socketData.disconnected) {
          await this.presenceService.disconnectConnection({
            connectionId: client.id,
          });
        }
      }
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger.warn(
        `Failed to renew lease for socket ${client.id} (user ${userId}): ${msg}`,
      );
    }
  }

  private extractRawUserId(socket: Socket): unknown {
    const auth = socket.handshake.auth as Record<string, unknown> | undefined;
    if (auth?.['userId'] !== undefined) {
      return auth['userId'];
    }
    if (auth?.['user_id'] !== undefined) {
      return auth['user_id'];
    }

    const query = socket.handshake.query as Record<string, unknown> | undefined;
    if (query?.['userId'] !== undefined) {
      return Array.isArray(query['userId'])
        ? query['userId'][0]
        : query['userId'];
    }
    if (query?.['user_id'] !== undefined) {
      return Array.isArray(query['user_id'])
        ? query['user_id'][0]
        : query['user_id'];
    }

    return undefined;
  }
}
