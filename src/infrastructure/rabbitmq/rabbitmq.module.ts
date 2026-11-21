import {
  Global,
  Inject,
  Injectable,
  Logger,
  Module,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import * as amqp from 'amqplib';
import { APP_CONFIG, AppConfig } from '../config/env.config';
import {
  PublishMessageInput,
  RABBITMQ_PUBLISHER,
  RabbitMqPublisherPort,
} from './rabbitmq-publisher.interface';

@Injectable()
export class AmqplibRabbitMqPublisher
  implements RabbitMqPublisherPort, OnModuleInit, OnModuleDestroy
{
  private readonly logger = new Logger(AmqplibRabbitMqPublisher.name);
  private connection: amqp.ChannelModel | null = null;
  private channel: amqp.ConfirmChannel | null = null;
  private connectPromise: Promise<void> | null = null;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private reconnectAttempts = 0;
  private isShuttingDown = false;
  private readonly assertedExchanges = new Set<string>();
  private readonly reconnectedListeners = new Set<() => void>();

  public constructor(@Inject(APP_CONFIG) private readonly config: AppConfig) {}

  public onModuleInit(): void {
    // Initiate connection asynchronously so temporary RabbitMQ outages never block service startup or WebSockets
    void this.ensureConnected().catch((error: unknown) => {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger.warn(
        `Initial RabbitMQ connection unavailable (${msg}); reconnecting in background`,
      );
    });
  }

  public isConnected(): boolean {
    return this.connection !== null && this.channel !== null;
  }

  public onReconnected(listener: () => void): () => void {
    this.reconnectedListeners.add(listener);
    return () => {
      this.reconnectedListeners.delete(listener);
    };
  }

  public async publish(input: PublishMessageInput): Promise<void> {
    if (this.isShuttingDown) {
      throw new Error('RabbitMQ publisher is shutting down');
    }

    if (!this.channel) {
      await this.ensureConnected();
    }

    const activeChannel = this.channel;
    if (!activeChannel) {
      throw new Error('RabbitMQ confirm channel is not available');
    }

    if (!this.assertedExchanges.has(input.exchange)) {
      await activeChannel.assertExchange(input.exchange, 'topic', {
        durable: true,
      });
      this.assertedExchanges.add(input.exchange);
    }

    const buffer = Buffer.from(JSON.stringify(input.payload), 'utf8');

    await new Promise<void>((resolve, reject) => {
      try {
        activeChannel.publish(
          input.exchange,
          input.routingKey,
          buffer,
          {
            persistent: true,
            contentType: 'application/json',
            contentEncoding: 'utf-8',
            messageId: input.messageId,
            timestamp: Math.floor(input.occurredAt.getTime() / 1000),
            type: String(input.payload['type'] ?? input.routingKey),
          },
          (err) => {
            if (err) {
              reject(err instanceof Error ? err : new Error(String(err)));
              return;
            }
            resolve();
          },
        );
      } catch (error) {
        reject(error instanceof Error ? error : new Error(String(error)));
      }
    });
  }

  public async forceDisconnectForTesting(): Promise<void> {
    const currentConn = this.connection;
    this.clearActiveHandles();
    if (currentConn) {
      await currentConn.close().catch(() => undefined);
    }
  }

  public async onModuleDestroy(): Promise<void> {
    this.isShuttingDown = true;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    const ch = this.channel;
    const conn = this.connection;
    this.clearActiveHandles();

    if (ch) {
      await ch.waitForConfirms().catch(() => undefined);
      await ch.close().catch(() => undefined);
    }
    if (conn) {
      await conn.close().catch(() => undefined);
    }
  }

  private async ensureConnected(): Promise<void> {
    if (this.channel && this.connection) {
      return;
    }

    if (this.connectPromise) {
      return this.connectPromise;
    }

    this.connectPromise = this.connectInternal().finally(() => {
      this.connectPromise = null;
    });

    return this.connectPromise;
  }

  private async connectInternal(): Promise<void> {
    if (this.isShuttingDown) {
      return;
    }

    try {
      const conn = await amqp.connect(this.config.rabbitmqUrl, {
        timeout: 4_000,
      });

      if (this.isShuttingDown) {
        await conn.close().catch(() => undefined);
        return;
      }

      conn.on('error', (error: Error) => {
        if (!this.isShuttingDown) {
          this.logger.error(`RabbitMQ connection error: ${error.message}`);
        }
      });

      conn.on('close', () => {
        if (this.connection === conn) {
          this.clearActiveHandles();
          if (!this.isShuttingDown) {
            this.logger.warn(
              'RabbitMQ connection closed; scheduling reconnect',
            );
            this.scheduleReconnect();
          }
        }
      });

      const confirmChannel = await conn.createConfirmChannel();

      confirmChannel.on('error', (error: Error) => {
        if (!this.isShuttingDown) {
          this.logger.error(`RabbitMQ channel error: ${error.message}`);
        }
      });

      confirmChannel.on('close', () => {
        if (this.channel === confirmChannel) {
          this.channel = null;
          this.assertedExchanges.clear();
          if (!this.isShuttingDown && this.connection === conn) {
            this.scheduleReconnect();
          }
        }
      });

      await confirmChannel.assertExchange(
        this.config.rabbitmqExchange,
        'topic',
        { durable: true },
      );

      this.connection = conn;
      this.channel = confirmChannel;
      this.assertedExchanges.add(this.config.rabbitmqExchange);
      this.reconnectAttempts = 0;

      if (this.reconnectTimer) {
        clearTimeout(this.reconnectTimer);
        this.reconnectTimer = null;
      }

      this.logger.log(
        `Connected to RabbitMQ and asserted durable topic exchange "${this.config.rabbitmqExchange}"`,
      );

      for (const listener of this.reconnectedListeners) {
        try {
          listener();
        } catch (error) {
          const msg = error instanceof Error ? error.message : String(error);
          this.logger.error(`Reconnected listener error: ${msg}`);
        }
      }
    } catch (error) {
      this.clearActiveHandles();
      this.scheduleReconnect();
      throw error;
    }
  }

  private clearActiveHandles(): void {
    this.channel = null;
    this.connection = null;
    this.assertedExchanges.clear();
  }

  private scheduleReconnect(): void {
    if (this.isShuttingDown || this.reconnectTimer) {
      return;
    }

    this.reconnectAttempts += 1;
    const delayMs = Math.min(
      this.config.rabbitmqPublishBaseDelayMs *
        Math.pow(2, Math.min(this.reconnectAttempts - 1, 5)),
      5_000,
    );

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      void this.ensureConnected().catch((error: unknown) => {
        const msg = error instanceof Error ? error.message : String(error);
        this.logger.warn(
          `RabbitMQ reconnect attempt #${this.reconnectAttempts} failed: ${msg}`,
        );
      });
    }, delayMs);
    this.reconnectTimer.unref();
  }
}

@Global()
@Module({
  providers: [
    AmqplibRabbitMqPublisher,
    {
      provide: RABBITMQ_PUBLISHER,
      useExisting: AmqplibRabbitMqPublisher,
    },
  ],
  exports: [RABBITMQ_PUBLISHER, AmqplibRabbitMqPublisher],
})
export class RabbitMqModule {}
