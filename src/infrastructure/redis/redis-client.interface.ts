export const REDIS_CLIENT = Symbol('REDIS_CLIENT');

export type RedisPubSubHandler = (channel: string, message: string) => void;

export interface RedisClientPort {
  evalScript<TResult = unknown>(
    script: string,
    keys: readonly string[],
    args: readonly (string | number)[],
  ): Promise<TResult>;

  lpushAndTrim(key: string, value: string, maxItems: number): Promise<void>;

  lrange(key: string, start: number, stop: number): Promise<string[]>;

  publishMessage(channel: string, message: string): Promise<void>;

  subscribeChannel(
    channel: string,
    handler: RedisPubSubHandler,
  ): Promise<() => Promise<void>>;

  ping(): Promise<boolean>;
}
