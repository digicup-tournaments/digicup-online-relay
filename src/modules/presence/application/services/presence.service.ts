import { randomUUID } from 'node:crypto';
import {
  Inject,
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import {
  APP_CONFIG,
  AppConfig,
} from '../../../../infrastructure/config/env.config';
import {
  normalizeAndValidateConnectionId,
  normalizeAndValidateUserId,
  PresenceSnapshot,
  PresenceStatus,
  UserPresence,
} from '../../domain/entities/user-presence.entity';
import {
  PRESENCE_EVENT_PUBLISHER,
  PresenceEventPublisher,
  PresenceStatusChangedEvent,
} from '../../domain/events/presence-status-changed.event';
import {
  ExpiredSweepResult,
  PRESENCE_REPOSITORY,
  PresenceRepository,
  RegisterConnectionResult,
  UnregisterConnectionResult,
} from '../../domain/repositories/presence.repository.interface';
import {
  ConnectUserCommand,
  DisconnectConnectionCommand,
  RenewHeartbeatCommand,
  validateConnectUserCommand,
  validateDisconnectCommand,
} from '../dto/presence.dto';

export interface PresenceStatusTransitionNotification {
  readonly userId: string;
  readonly status: PresenceStatus;
  readonly occurredAt: string;
}

@Injectable()
export class PresenceService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(PresenceService.name);
  private readonly instanceId = randomUUID();
  private readonly localStateListeners = new Set<() => void>();
  private readonly localStatusTransitionListeners = new Set<
    (event: PresenceStatusTransitionNotification) => void
  >();
  private unsubscribeRedisNotifications: (() => Promise<void>) | null = null;
  private unsubscribeRedisStatusTransitions: (() => Promise<void>) | null =
    null;

  public constructor(
    @Inject(PRESENCE_REPOSITORY)
    private readonly presenceRepository: PresenceRepository,
    @Inject(PRESENCE_EVENT_PUBLISHER)
    private readonly eventPublisher: PresenceEventPublisher,
    @Inject(APP_CONFIG) private readonly config: AppConfig,
  ) {}

  public async onModuleInit(): Promise<void> {
    try {
      this.unsubscribeRedisNotifications =
        await this.presenceRepository.subscribeStateChanged(
          (originInstanceId: string) => {
            if (originInstanceId !== this.instanceId) {
              this.emitLocalStateChanged();
            }
          },
        );
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger.warn(
        `Could not subscribe to Redis presence state channel: ${msg}`,
      );
    }

    try {
      this.unsubscribeRedisStatusTransitions =
        await this.presenceRepository.subscribeStatusTransitions((message) => {
          if (message.originInstanceId !== this.instanceId) {
            this.emitLocalStatusTransition({
              userId: message.userId,
              status: message.status,
              occurredAt: message.occurredAt,
            });
          }
        });
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger.warn(
        `Could not subscribe to Redis status transition channel: ${msg}`,
      );
    }
  }

  public async onModuleDestroy(): Promise<void> {
    if (this.unsubscribeRedisNotifications) {
      await this.unsubscribeRedisNotifications().catch(() => undefined);
      this.unsubscribeRedisNotifications = null;
    }
    if (this.unsubscribeRedisStatusTransitions) {
      await this.unsubscribeRedisStatusTransitions().catch(() => undefined);
      this.unsubscribeRedisStatusTransitions = null;
    }
    this.localStateListeners.clear();
    this.localStatusTransitionListeners.clear();
  }

  public async connectUser(
    command: ConnectUserCommand,
  ): Promise<RegisterConnectionResult> {
    const validated = validateConnectUserCommand(command);

    const result = await this.presenceRepository.registerConnection({
      userId: validated.userId,
      connectionId: validated.connectionId,
      leaseTtlMs: this.config.presenceLeaseTtlMs,
      nowMs: validated.nowMs,
    });

    if (result.statusChanged) {
      await this.handleEffectiveStatusTransition(
        result.userId,
        'online',
        validated.nowMs ? new Date(validated.nowMs) : new Date(),
      );
    }

    await this.broadcastStateMutation();
    return result;
  }

  public async disconnectConnection(
    command: DisconnectConnectionCommand,
  ): Promise<UnregisterConnectionResult> {
    const validated = validateDisconnectCommand(command);

    const result = await this.presenceRepository.unregisterConnection({
      connectionId: validated.connectionId,
      nowMs: validated.nowMs,
    });

    if (!result.found) {
      return result;
    }

    if (result.statusChanged && result.userId !== null) {
      await this.handleEffectiveStatusTransition(
        result.userId,
        'offline',
        validated.nowMs ? new Date(validated.nowMs) : new Date(),
      );
    }

    await this.broadcastStateMutation();
    return result;
  }

  public async renewHeartbeat(
    command: RenewHeartbeatCommand,
  ): Promise<boolean> {
    const connectionId = normalizeAndValidateConnectionId(command.connectionId);
    return this.presenceRepository.renewConnectionLease({
      connectionId,
      leaseTtlMs: this.config.presenceLeaseTtlMs,
      nowMs: command.nowMs,
    });
  }

  public async reconcileExpiredConnections(
    nowMs: number = Date.now(),
    batchSize = 200,
  ): Promise<ExpiredSweepResult> {
    let totalReaped = 0;
    const allOfflineUserIds: string[] = [];

    while (true) {
      const batch = await this.presenceRepository.reapExpiredConnections(
        nowMs,
        batchSize,
      );

      totalReaped += batch.reapedConnectionCount;
      for (const offlineUserId of batch.offlineUserIds) {
        allOfflineUserIds.push(offlineUserId);
        await this.handleEffectiveStatusTransition(
          offlineUserId,
          'offline',
          new Date(nowMs),
        );
      }

      if (batch.reapedConnectionCount < batchSize) {
        break;
      }
    }

    if (totalReaped > 0) {
      this.logger.log(
        `Reconciled ${totalReaped} expired connection(s); ${allOfflineUserIds.length} user(s) transitioned offline`,
      );
      await this.broadcastStateMutation();
    }

    return {
      reapedConnectionCount: totalReaped,
      offlineUserIds: allOfflineUserIds,
    };
  }

  public async getUserPresence(userId: string): Promise<UserPresence> {
    const normalized = normalizeAndValidateUserId(userId);
    return this.presenceRepository.getUserPresence(normalized);
  }

  public async getUsersPresenceStatuses(
    userIds: readonly string[],
  ): Promise<Record<string, PresenceStatus>> {
    const normalized = Array.from(
      new Set(userIds.map((id) => normalizeAndValidateUserId(id))),
    );
    return this.presenceRepository.getUsersPresenceStatuses(normalized);
  }

  public async getPresenceSnapshot(
    recentEventsLimit = 30,
  ): Promise<PresenceSnapshot> {
    return this.presenceRepository.getPresenceSnapshot(recentEventsLimit);
  }

  public onStateChanged(listener: () => void): () => void {
    this.localStateListeners.add(listener);
    return () => {
      this.localStateListeners.delete(listener);
    };
  }

  public onStatusTransition(
    listener: (event: PresenceStatusTransitionNotification) => void,
  ): () => void {
    this.localStatusTransitionListeners.add(listener);
    return () => {
      this.localStatusTransitionListeners.delete(listener);
    };
  }

  private async handleEffectiveStatusTransition(
    userId: string,
    status: 'online' | 'offline',
    occurredAt: Date,
  ): Promise<void> {
    const domainEvent = PresenceStatusChangedEvent.create(
      userId,
      status,
      occurredAt,
    );
    const occurredAtIso = domainEvent.occurredAt.toISOString();

    try {
      await this.presenceRepository.recordRecentStatusEvent({
        eventId: domainEvent.eventId,
        userId: domainEvent.userId,
        status: domainEvent.status,
        occurredAt: occurredAtIso,
      });
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger.warn(`Failed to record recent status event in Redis: ${msg}`);
    }

    // Fan out status transitions to local and cross-instance WebSocket subscribers
    const transition: PresenceStatusTransitionNotification = {
      userId: domainEvent.userId,
      status: domainEvent.status,
      occurredAt: occurredAtIso,
    };
    this.emitLocalStatusTransition(transition);
    await this.presenceRepository.publishStatusTransition({
      originInstanceId: this.instanceId,
      ...transition,
    });

    // Non-blocking publication to RabbitMQ so broker issues never stall presence operations
    try {
      this.eventPublisher.publishStatusChanged(domainEvent);
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger.error(
        `Unexpected error enqueueing presence event ${domainEvent.eventId}: ${msg}`,
      );
    }
  }

  private async broadcastStateMutation(): Promise<void> {
    this.emitLocalStateChanged();
    await this.presenceRepository.notifyStateChanged(this.instanceId);
  }

  private emitLocalStateChanged(): void {
    for (const listener of this.localStateListeners) {
      try {
        listener();
      } catch (error) {
        const msg = error instanceof Error ? error.message : String(error);
        this.logger.error(`Presence state listener error: ${msg}`);
      }
    }
  }

  private emitLocalStatusTransition(
    transition: PresenceStatusTransitionNotification,
  ): void {
    for (const listener of this.localStatusTransitionListeners) {
      try {
        listener(transition);
      } catch (error) {
        const msg = error instanceof Error ? error.message : String(error);
        this.logger.error(`Presence status transition listener error: ${msg}`);
      }
    }
  }
}
