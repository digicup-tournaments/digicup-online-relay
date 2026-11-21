import { randomUUID } from 'node:crypto';
import { PresenceStatus } from '../entities/user-presence.entity';

export const PRESENCE_EVENT_PUBLISHER = Symbol('PRESENCE_EVENT_PUBLISHER');

export class PresenceStatusChangedEvent {
  public readonly type = 'presence.updated' as const;

  public constructor(
    public readonly eventId: string,
    public readonly userId: string,
    public readonly status: PresenceStatus,
    public readonly occurredAt: Date,
  ) {}

  public static create(
    userId: string,
    status: PresenceStatus,
    occurredAt: Date = new Date(),
  ): PresenceStatusChangedEvent {
    return new PresenceStatusChangedEvent(
      randomUUID(),
      userId,
      status,
      occurredAt,
    );
  }
}

export interface PresenceEventPublisher {
  publishStatusChanged(event: PresenceStatusChangedEvent): void;
}
