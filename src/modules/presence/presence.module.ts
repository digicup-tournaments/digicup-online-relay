import { Module } from '@nestjs/common';
import { MonolithPresencePublisher } from '../../integrations/monolith/publishers/monolith-presence.publisher';
import { PresenceReconciliationService } from './application/services/presence-reconciliation.service';
import { PresenceService } from './application/services/presence.service';
import { PRESENCE_EVENT_PUBLISHER } from './domain/events/presence-status-changed.event';
import { PRESENCE_REPOSITORY } from './domain/repositories/presence.repository.interface';
import { RedisPresenceRepository } from './infrastructure/persistence/redis-presence.repository';
import { PresenceGateway } from './presentation/websocket/presence.gateway';

@Module({
  providers: [
    RedisPresenceRepository,
    {
      provide: PRESENCE_REPOSITORY,
      useExisting: RedisPresenceRepository,
    },
    MonolithPresencePublisher,
    {
      provide: PRESENCE_EVENT_PUBLISHER,
      useExisting: MonolithPresencePublisher,
    },
    PresenceService,
    PresenceReconciliationService,
    PresenceGateway,
  ],
  exports: [PresenceService, MonolithPresencePublisher, PresenceReconciliationService],
})
export class PresenceModule {}
