import { describe, expect, it, vi } from 'vitest';
import { loadAppConfig } from '../../src/infrastructure/config/env.config';
import {
  PRESENCE_UPDATED_ROUTING_KEY,
  PresenceUpdatedContractSchema,
  toPresenceUpdatedContract,
} from '../../src/integrations/monolith/contracts/presence-updated.contract';
import { PresenceService } from '../../src/modules/presence/application/services/presence.service';
import {
  normalizeAndValidateUserId,
  UserPresence,
} from '../../src/modules/presence/domain/entities/user-presence.entity';
import {
  PresenceEventPublisher,
  PresenceStatusChangedEvent,
} from '../../src/modules/presence/domain/events/presence-status-changed.event';
import { PresenceRepository } from '../../src/modules/presence/domain/repositories/presence.repository.interface';
import { InvalidUserIdError } from '../../src/shared/errors/domain.errors';

describe('Domain validation, contracts, and configuration', () => {
  it('validates and trims valid user_id values and rejects invalid ones', () => {
    expect(normalizeAndValidateUserId('  123  ')).toBe('123');
    expect(normalizeAndValidateUserId('user_abc-01:test@domain.com')).toBe(
      'user_abc-01:test@domain.com',
    );

    expect(() => normalizeAndValidateUserId('')).toThrow(InvalidUserIdError);
    expect(() => normalizeAndValidateUserId('   ')).toThrow(InvalidUserIdError);
    expect(() => normalizeAndValidateUserId('<script>alert(1)</script>')).toThrow(
      InvalidUserIdError,
    );
    expect(() => normalizeAndValidateUserId('a'.repeat(129))).toThrow(
      InvalidUserIdError,
    );
    expect(() => normalizeAndValidateUserId(null)).toThrow(InvalidUserIdError);
  });

  it('maps PresenceStatusChangedEvent to the exact RabbitMQ monolith contract', () => {
    const occurredAt = new Date('2026-11-13T15:00:00.000Z');
    const event = PresenceStatusChangedEvent.create('123', 'online', occurredAt);
    const payload = toPresenceUpdatedContract(event);

    expect(PresenceUpdatedContractSchema.parse(payload)).toEqual({
      event_id: event.eventId,
      type: PRESENCE_UPDATED_ROUTING_KEY,
      user_id: '123',
      status: 'online',
      occurred_at: '2026-11-13T15:00:00.000Z',
    });
  });

  it('strictly disables simulated identity and manual test mode in production', () => {
    const prodConfig = loadAppConfig({
      NODE_ENV: 'production',
      MANUAL_TEST_MODE: 'true',
    });
    expect(prodConfig.manualTestMode).toBe(false);
    expect(prodConfig.simulatedIdentityEnabled).toBe(false);

    const devEnabled = loadAppConfig({
      NODE_ENV: 'development',
      MANUAL_TEST_MODE: 'true',
    });
    expect(devEnabled.manualTestMode).toBe(true);
    expect(devEnabled.simulatedIdentityEnabled).toBe(true);

    const devDisabled = loadAppConfig({
      NODE_ENV: 'development',
      MANUAL_TEST_MODE: 'false',
    });
    expect(devDisabled.manualTestMode).toBe(false);
    expect(devDisabled.simulatedIdentityEnabled).toBe(false);
  });

  it('disables PostgreSQL by default and requires DATABASE_URL only when DATABASE_ENABLED=true', () => {
    const defaultConfig = loadAppConfig({ NODE_ENV: 'development' });
    expect(defaultConfig.databaseEnabled).toBe(false);
    expect(defaultConfig.databaseUrl).toBeUndefined();

    expect(() =>
      loadAppConfig({
        NODE_ENV: 'development',
        DATABASE_ENABLED: 'true',
      }),
    ).toThrow(/DATABASE_URL is required when DATABASE_ENABLED=true/);

    const enabledConfig = loadAppConfig({
      NODE_ENV: 'development',
      DATABASE_ENABLED: 'true',
      DATABASE_URL: 'postgresql://digicup:digicup@localhost:5432/digicup',
    });
    expect(enabledConfig.databaseEnabled).toBe(true);
    expect(enabledConfig.databaseUrl).toBe(
      'postgresql://digicup:digicup@localhost:5432/digicup',
    );
  });

  it('publishes domain events only when effective status changes', async () => {
    const published: PresenceStatusChangedEvent[] = [];
    const publisher: PresenceEventPublisher = {
      publishStatusChanged: (ev) => {
        published.push(ev);
      },
    };

    const repository: PresenceRepository = {
      registerConnection: vi
        .fn()
        .mockResolvedValueOnce({
          userId: '123',
          status: 'online',
          statusChanged: true,
          activeConnectionCount: 1,
        })
        .mockResolvedValueOnce({
          userId: '123',
          status: 'online',
          statusChanged: false,
          activeConnectionCount: 2,
        }),
      unregisterConnection: vi
        .fn()
        .mockResolvedValueOnce({
          found: true,
          userId: '123',
          status: 'online',
          statusChanged: false,
          activeConnectionCount: 1,
        })
        .mockResolvedValueOnce({
          found: true,
          userId: '123',
          status: 'offline',
          statusChanged: true,
          activeConnectionCount: 0,
        }),
      renewConnectionLease: vi.fn().mockResolvedValue(true),
      reapExpiredConnections: vi.fn().mockResolvedValue({
        reapedConnectionCount: 0,
        offlineUserIds: [],
      }),
      getUserPresence: vi.fn().mockResolvedValue(UserPresence.offline('123')),
      getUsersPresenceStatuses: vi.fn().mockResolvedValue({}),
      getPresenceSnapshot: vi.fn(),
      recordRecentStatusEvent: vi.fn().mockResolvedValue(undefined),
      notifyStateChanged: vi.fn().mockResolvedValue(undefined),
      subscribeStateChanged: vi.fn().mockResolvedValue(async () => undefined),
      publishStatusTransition: vi.fn().mockResolvedValue(undefined),
      subscribeStatusTransitions: vi
        .fn()
        .mockResolvedValue(async () => undefined),
    };

    const service = new PresenceService(
      repository,
      publisher,
      loadAppConfig({ NODE_ENV: 'test' }),
    );

    await service.connectUser({ userId: '123', connectionId: 'sock-1' });
    await service.connectUser({ userId: '123', connectionId: 'sock-2' });
    await service.disconnectConnection({ connectionId: 'sock-1' });
    await service.disconnectConnection({ connectionId: 'sock-2' });

    expect(published).toHaveLength(2);
    expect(published[0]?.status).toBe('online');
    expect(published[1]?.status).toBe('offline');
  });
});
