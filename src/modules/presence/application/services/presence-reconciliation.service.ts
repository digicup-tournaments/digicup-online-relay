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
import { PresenceService } from './presence.service';

@Injectable()
export class PresenceReconciliationService
  implements OnModuleInit, OnModuleDestroy
{
  private readonly logger = new Logger(PresenceReconciliationService.name);
  private timer: NodeJS.Timeout | null = null;
  private isSweeping = false;
  private isDestroyed = false;

  public constructor(
    @Inject(PresenceService) private readonly presenceService: PresenceService,
    @Inject(APP_CONFIG) private readonly config: AppConfig,
  ) {}

  public onModuleInit(): void {
    // Immediate reconciliation pass on startup to clean any already-expired leases
    void this.runSweep();

    this.timer = setInterval(() => {
      void this.runSweep();
    }, this.config.presenceReconcileIntervalMs);
    this.timer.unref();
  }

  public onModuleDestroy(): void {
    this.isDestroyed = true;
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  public async runSweep(): Promise<void> {
    if (this.isSweeping || this.isDestroyed) {
      return;
    }

    this.isSweeping = true;
    try {
      await this.presenceService.reconcileExpiredConnections();
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger.error(`Expired presence reconciliation failed: ${msg}`);
    } finally {
      this.isSweeping = false;
    }
  }
}
