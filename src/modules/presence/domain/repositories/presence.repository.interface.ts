import {
  PresenceSnapshot,
  PresenceStatus,
  RecentPresenceEventRecord,
  UserPresence,
} from '../entities/user-presence.entity';

export const PRESENCE_REPOSITORY = Symbol('PRESENCE_REPOSITORY');

export interface RegisterConnectionParams {
  readonly userId: string;
  readonly connectionId: string;
  readonly leaseTtlMs: number;
  readonly nowMs?: number;
}

export interface RegisterConnectionResult {
  readonly userId: string;
  readonly status: PresenceStatus;
  readonly statusChanged: boolean;
  readonly activeConnectionCount: number;
}

export interface UnregisterConnectionParams {
  readonly connectionId: string;
  readonly nowMs?: number;
}

export interface UnregisterConnectionResult {
  readonly found: boolean;
  readonly userId: string | null;
  readonly status: PresenceStatus;
  readonly statusChanged: boolean;
  readonly activeConnectionCount: number;
}

export interface RenewLeaseParams {
  readonly connectionId: string;
  readonly leaseTtlMs: number;
  readonly nowMs?: number;
}

export interface ExpiredSweepResult {
  readonly reapedConnectionCount: number;
  readonly offlineUserIds: readonly string[];
}

export interface PresenceStatusTransitionMessage {
  readonly originInstanceId: string;
  readonly userId: string;
  readonly status: PresenceStatus;
  readonly occurredAt: string;
}

export interface PresenceRepository {
  registerConnection(
    params: RegisterConnectionParams,
  ): Promise<RegisterConnectionResult>;

  unregisterConnection(
    params: UnregisterConnectionParams,
  ): Promise<UnregisterConnectionResult>;

  renewConnectionLease(params: RenewLeaseParams): Promise<boolean>;

  reapExpiredConnections(
    nowMs?: number,
    batchSize?: number,
  ): Promise<ExpiredSweepResult>;

  getUserPresence(userId: string): Promise<UserPresence>;

  getUsersPresenceStatuses(
    userIds: readonly string[],
  ): Promise<Record<string, PresenceStatus>>;

  getPresenceSnapshot(recentEventsLimit?: number): Promise<PresenceSnapshot>;

  recordRecentStatusEvent(
    event: RecentPresenceEventRecord,
    maxEvents?: number,
  ): Promise<void>;

  notifyStateChanged(originInstanceId: string): Promise<void>;

  subscribeStateChanged(
    listener: (originInstanceId: string) => void,
  ): Promise<() => Promise<void>>;

  publishStatusTransition(
    message: PresenceStatusTransitionMessage,
  ): Promise<void>;

  subscribeStatusTransitions(
    listener: (message: PresenceStatusTransitionMessage) => void,
  ): Promise<() => Promise<void>>;
}
