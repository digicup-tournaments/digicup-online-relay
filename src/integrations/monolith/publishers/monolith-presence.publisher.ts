import {
  Inject,
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { APP_CONFIG, AppConfig } from '../../../infrastructure/config/env.config';
import {
  RABBITMQ_PUBLISHER,
  RabbitMqPublisherPort,
} from '../../../infrastructure/rabbitmq/rabbitmq-publisher.interface';
import {
  PresenceEventPublisher,
  PresenceStatusChangedEvent,
} from '../../../modules/presence/domain/events/presence-status-changed.event';
import {
  PRESENCE_UPDATED_ROUTING_KEY,
  PresenceUpdatedContract,
  toPresenceUpdatedContract,
} from '../contracts/presence-updated.contract';

interface QueuedPresenceMessage {
  readonly contract: PresenceUpdatedContract;
  readonly occurredAt: Date;
  attempts: number;
}

@Injectable()
export class MonolithPresencePublisher
  implements PresenceEventPublisher, OnModuleInit, OnModuleDestroy
{
  private readonly logger = new Logger(MonolithPresencePublisher.name);
  private readonly queue: QueuedPresenceMessage[] = [];
  private isProcessing = false;
  private isShuttingDown = false;
  private retryTimer: NodeJS.Timeout | null = null;
  private retryWakeup: (() => void) | null = null;
  private unsubscribeReconnect: (() => void) | null = null;
  private readonly idleResolvers = new Set<() => void>();

  public constructor(
    @Inject(RABBITMQ_PUBLISHER)
    private readonly rabbitMqPublisher: RabbitMqPublisherPort,
    @Inject(APP_CONFIG) private readonly config: AppConfig,
  ) {}

  public onModuleInit(): void {
    this.unsubscribeReconnect = this.rabbitMqPublisher.onReconnected(() => {
      this.wakeRetry();
      void this.processQueue();
    });
  }

  public publishStatusChanged(event: PresenceStatusChangedEvent): void {
    if (this.isShuttingDown) {
      this.logger.warn(
        `Dropping presence event ${event.eventId} for user ${event.userId} because publisher is shutting down`,
      );
      return;
    }

    const contract = toPresenceUpdatedContract(event);

    if (this.queue.length >= this.config.rabbitmqMaxBufferSize) {
      const dropped = this.queue.shift();
      this.logger.error(
        `RabbitMQ outbound buffer full (${this.config.rabbitmqMaxBufferSize}); dropping oldest event ${dropped?.contract.event_id ?? 'unknown'}`,
      );
    }

    this.queue.push({
      contract,
      occurredAt: event.occurredAt,
      attempts: 0,
    });

    void this.processQueue();
  }

  public getPendingCount(): number {
    return this.queue.length;
  }

  public async waitForIdle(timeoutMs = 5_000): Promise<void> {
    if (!this.isProcessing && this.queue.length === 0) {
      return;
    }

    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.idleResolvers.delete(onIdle);
        reject(new Error('Timed out waiting for presence publisher queue'));
      }, timeoutMs);

      const onIdle = (): void => {
        clearTimeout(timer);
        this.idleResolvers.delete(onIdle);
        resolve();
      };

      this.idleResolvers.add(onIdle);
    });
  }

  public async onModuleDestroy(): Promise<void> {
    this.isShuttingDown = true;
    this.wakeRetry();
    if (this.unsubscribeReconnect) {
      this.unsubscribeReconnect();
      this.unsubscribeReconnect = null;
    }
    this.notifyIdleIfDrained();
  }

  private async processQueue(): Promise<void> {
    if (this.isProcessing || this.isShuttingDown) {
      return;
    }

    this.isProcessing = true;
    try {
      while (!this.isShuttingDown && this.queue.length > 0) {
        const current = this.queue[0];
        if (!current) {
          break;
        }

        try {
          await this.rabbitMqPublisher.publish({
            exchange: this.config.rabbitmqExchange,
            routingKey: PRESENCE_UPDATED_ROUTING_KEY,
            messageId: current.contract.event_id,
            payload: current.contract,
            occurredAt: current.occurredAt,
          });

          this.queue.shift();
        } catch (error) {
          current.attempts += 1;
          const reason = error instanceof Error ? error.message : String(error);

          if (current.attempts > this.config.rabbitmqPublishMaxRetries) {
            this.queue.shift();
            this.logger.error(
              `Exhausted ${this.config.rabbitmqPublishMaxRetries} retries publishing presence.updated ` +
                `[event_id=${current.contract.event_id}, user_id=${current.contract.user_id}, status=${current.contract.status}]: ${reason}`,
            );
            continue;
          }

          const delayMs = Math.min(
            this.config.rabbitmqPublishBaseDelayMs *
              Math.pow(2, current.attempts - 1),
            5_000,
          );

          this.logger.warn(
            `Failed to publish presence.updated [event_id=${current.contract.event_id}, user_id=${current.contract.user_id}, ` +
              `status=${current.contract.status}] (attempt ${current.attempts}/${this.config.rabbitmqPublishMaxRetries + 1}): ${reason}. Retrying in ${delayMs}ms`,
          );

          await this.sleepWithWakeup(delayMs);
        }
      }
    } finally {
      this.isProcessing = false;
      this.notifyIdleIfDrained();
    }
  }

  private sleepWithWakeup(delayMs: number): Promise<void> {
    if (this.isShuttingDown) {
      return Promise.resolve();
    }

    return new Promise<void>((resolve) => {
      const done = (): void => {
        if (this.retryTimer) {
          clearTimeout(this.retryTimer);
          this.retryTimer = null;
        }
        this.retryWakeup = null;
        resolve();
      };

      this.retryWakeup = done;
      this.retryTimer = setTimeout(done, delayMs);
      this.retryTimer.unref();
    });
  }

  private wakeRetry(): void {
    if (this.retryWakeup) {
      this.retryWakeup();
    }
  }

  private notifyIdleIfDrained(): void {
    if (!this.isProcessing && this.queue.length === 0) {
      for (const resolve of [...this.idleResolvers]) {
        resolve();
      }
    }
  }
}
