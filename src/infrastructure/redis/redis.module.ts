import {
  Global,
  Inject,
  Injectable,
  Logger,
  Module,
  OnModuleDestroy,
} from '@nestjs/common';
import Redis from 'ioredis';
import { APP_CONFIG, AppConfig } from '../config/env.config';
import {
  REDIS_CLIENT,
  RedisClientPort,
  RedisPubSubHandler,
} from './redis-client.interface';

@Injectable()
export class IoRedisClient implements RedisClientPort, OnModuleDestroy {
  private readonly logger = new Logger(IoRedisClient.name);
  private readonly client: Redis;
  private subscriber: Redis | null = null;
  private readonly channelHandlers = new Map<string, Set<RedisPubSubHandler>>();
  private isClosing = false;

  public constructor(@Inject(APP_CONFIG) private readonly config: AppConfig) {
    this.client = new Redis(config.redisUrl, {
      maxRetriesPerRequest: 3,
      enableReadyCheck: true,
      retryStrategy: (times) => Math.min(times * 200, 3_000),
    });

    this.client.on('error', (error) => {
      if (!this.isClosing) {
        this.logger.error(`Redis client error: ${error.message}`);
      }
    });
  }

  public getRawClient(): Redis {
    return this.client;
  }

  public async evalScript<TResult = unknown>(
    script: string,
    keys: readonly string[],
    args: readonly (string | number)[],
  ): Promise<TResult> {
    const result = await this.client.eval(
      script,
      keys.length,
      ...keys,
      ...args.map((arg) => String(arg)),
    );
    return result as TResult;
  }

  public async lpushAndTrim(
    key: string,
    value: string,
    maxItems: number,
  ): Promise<void> {
    const tx = this.client.multi();
    tx.lpush(key, value);
    tx.ltrim(key, 0, Math.max(0, maxItems - 1));
    await tx.exec();
  }

  public async lrange(
    key: string,
    start: number,
    stop: number,
  ): Promise<string[]> {
    return this.client.lrange(key, start, stop);
  }

  public async publishMessage(channel: string, message: string): Promise<void> {
    await this.client.publish(channel, message);
  }

  public async subscribeChannel(
    channel: string,
    handler: RedisPubSubHandler,
  ): Promise<() => Promise<void>> {
    const sub = this.ensureSubscriber();
    let handlers = this.channelHandlers.get(channel);
    const shouldSubscribe = !handlers || handlers.size === 0;

    if (!handlers) {
      handlers = new Set();
      this.channelHandlers.set(channel, handlers);
    }
    handlers.add(handler);

    if (shouldSubscribe) {
      await sub.subscribe(channel);
    }

    return async () => {
      const current = this.channelHandlers.get(channel);
      if (!current) {
        return;
      }
      current.delete(handler);
      if (current.size === 0) {
        this.channelHandlers.delete(channel);
        if (this.subscriber && !this.isClosing) {
          await this.subscriber.unsubscribe(channel).catch(() => undefined);
        }
      }
    };
  }

  public async ping(): Promise<boolean> {
    try {
      const pong = await this.client.ping();
      return pong === 'PONG';
    } catch {
      return false;
    }
  }

  public async onModuleDestroy(): Promise<void> {
    this.isClosing = true;
    const tasks: Promise<unknown>[] = [];

    if (this.subscriber) {
      tasks.push(
        this.subscriber.quit().catch(() => {
          this.subscriber?.disconnect();
        }),
      );
      this.subscriber = null;
    }

    tasks.push(
      this.client.quit().catch(() => {
        this.client.disconnect();
      }),
    );

    await Promise.all(tasks);
  }

  private ensureSubscriber(): Redis {
    if (!this.subscriber) {
      this.subscriber = new Redis(this.config.redisUrl, {
        maxRetriesPerRequest: null,
        enableReadyCheck: true,
        retryStrategy: (times) => Math.min(times * 200, 3_000),
      });

      this.subscriber.on('error', (error) => {
        if (!this.isClosing) {
          this.logger.error(`Redis subscriber error: ${error.message}`);
        }
      });

      this.subscriber.on('message', (channel: string, message: string) => {
        const handlers = this.channelHandlers.get(channel);
        if (!handlers) {
          return;
        }
        for (const handler of handlers) {
          try {
            handler(channel, message);
          } catch (error) {
            const msg = error instanceof Error ? error.message : String(error);
            this.logger.error(`Redis pubsub handler error: ${msg}`);
          }
        }
      });
    }

    return this.subscriber;
  }
}

@Global()
@Module({
  providers: [
    IoRedisClient,
    {
      provide: REDIS_CLIENT,
      useExisting: IoRedisClient,
    },
  ],
  exports: [REDIS_CLIENT, IoRedisClient],
})
export class RedisModule {}
