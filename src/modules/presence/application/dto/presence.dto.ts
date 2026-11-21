import { z } from 'zod';
import {
  normalizeAndValidateConnectionId,
  normalizeAndValidateUserId,
} from '../../domain/entities/user-presence.entity';

export const HandshakeUserIdSchema = z
  .string({
    required_error: 'user_id is required in handshake',
    invalid_type_error: 'user_id must be a string',
  })
  .transform((val, ctx) => {
    try {
      return normalizeAndValidateUserId(val);
    } catch (error) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: error instanceof Error ? error.message : 'Invalid user_id',
      });
      return z.NEVER;
    }
  });

export const MAX_WATCH_BATCH_SIZE = 200;
export const MAX_WATCHED_USERS_PER_SOCKET = 500;

export const PresenceSubscriptionPayloadSchema = z.object({
  userIds: z
    .array(HandshakeUserIdSchema)
    .max(
      MAX_WATCH_BATCH_SIZE,
      `Cannot subscribe to more than ${MAX_WATCH_BATCH_SIZE} userIds at once`,
    )
    .transform((ids) => Array.from(new Set(ids))),
});

export interface ConnectUserCommand {
  readonly userId: string;
  readonly connectionId: string;
  readonly nowMs?: number;
}

export interface DisconnectConnectionCommand {
  readonly connectionId: string;
  readonly nowMs?: number;
}

export interface RenewHeartbeatCommand {
  readonly connectionId: string;
  readonly nowMs?: number;
}

export function validateConnectUserCommand(
  input: ConnectUserCommand,
): ConnectUserCommand {
  return {
    userId: normalizeAndValidateUserId(input.userId),
    connectionId: normalizeAndValidateConnectionId(input.connectionId),
    nowMs: input.nowMs,
  };
}

export function validateDisconnectCommand(
  input: DisconnectConnectionCommand,
): DisconnectConnectionCommand {
  return {
    connectionId: normalizeAndValidateConnectionId(input.connectionId),
    nowMs: input.nowMs,
  };
}
