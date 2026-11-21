import {
  InvalidConnectionIdError,
  InvalidUserIdError,
} from '../../../../shared/errors/domain.errors';

export type PresenceStatus = 'online' | 'offline';

const USER_ID_PATTERN = /^[a-zA-Z0-9._:@-]+$/;
const MAX_USER_ID_LENGTH = 128;
const MAX_CONNECTION_ID_LENGTH = 256;

export function normalizeAndValidateUserId(raw: unknown): string {
  if (typeof raw !== 'string') {
    throw new InvalidUserIdError('User ID must be a string');
  }

  const trimmed = raw.trim();
  if (trimmed.length === 0) {
    throw new InvalidUserIdError('User ID must not be empty');
  }

  if (trimmed.length > MAX_USER_ID_LENGTH) {
    throw new InvalidUserIdError(
      `User ID must not exceed ${MAX_USER_ID_LENGTH} characters`,
    );
  }

  if (!USER_ID_PATTERN.test(trimmed)) {
    throw new InvalidUserIdError(
      'User ID may only contain alphanumeric characters and . _ : @ -',
    );
  }

  return trimmed;
}

export function normalizeAndValidateConnectionId(raw: unknown): string {
  if (typeof raw !== 'string') {
    throw new InvalidConnectionIdError('Connection ID must be a string');
  }

  const trimmed = raw.trim();
  if (trimmed.length === 0 || trimmed.length > MAX_CONNECTION_ID_LENGTH) {
    throw new InvalidConnectionIdError(
      'Connection ID must be a non-empty string up to 256 characters',
    );
  }

  return trimmed;
}

export class UserPresence {
  public constructor(
    public readonly userId: string,
    public readonly status: PresenceStatus,
    public readonly connectionCount: number,
    public readonly connectionIds: readonly string[],
  ) {}

  public static offline(userId: string): UserPresence {
    return new UserPresence(userId, 'offline', 0, []);
  }
}

export interface OnlineUserSummary {
  readonly userId: string;
  readonly connectionCount: number;
  readonly connectionIds: readonly string[];
}

export interface RecentPresenceEventRecord {
  readonly eventId: string;
  readonly userId: string;
  readonly status: PresenceStatus;
  readonly occurredAt: string;
}

export interface PresenceSnapshot {
  readonly totalOnlineUsers: number;
  readonly totalActiveConnections: number;
  readonly onlineUsers: readonly OnlineUserSummary[];
  readonly recentEvents: readonly RecentPresenceEventRecord[];
  readonly capturedAt: string;
}
