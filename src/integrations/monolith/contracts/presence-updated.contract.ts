import { z } from 'zod';
import { PresenceStatusChangedEvent } from '../../../modules/presence/domain/events/presence-status-changed.event';

export const PRESENCE_UPDATED_ROUTING_KEY = 'presence.updated' as const;

export const PresenceUpdatedContractSchema = z.object({
  event_id: z.string().uuid(),
  type: z.literal(PRESENCE_UPDATED_ROUTING_KEY),
  user_id: z.string().min(1),
  status: z.enum(['online', 'offline']),
  occurred_at: z.string().datetime(),
});

export type PresenceUpdatedContract = z.infer<
  typeof PresenceUpdatedContractSchema
>;

export function toPresenceUpdatedContract(
  event: PresenceStatusChangedEvent,
): PresenceUpdatedContract {
  return PresenceUpdatedContractSchema.parse({
    event_id: event.eventId,
    type: PRESENCE_UPDATED_ROUTING_KEY,
    user_id: event.userId,
    status: event.status,
    occurred_at: event.occurredAt.toISOString(),
  });
}
