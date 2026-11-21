import 'dotenv/config';
import { z } from 'zod';

const booleanFromEnv = z
  .union([z.boolean(), z.string()])
  .transform((val) => {
    if (typeof val === 'boolean') {
      return val;
    }
    const normalized = val.trim().toLowerCase();
    if (['true', '1', 'yes', 'on'].includes(normalized)) {
      return true;
    }
    if (['false', '0', 'no', 'off', ''].includes(normalized)) {
      return false;
    }
    throw new Error(`Invalid boolean value "${val}"`);
  });

export const EnvSchema = z
  .object({
    NODE_ENV: z
      .enum(['development', 'test', 'production'])
      .default('development'),
    PORT: z.coerce.number().int().min(0).max(65535).default(3000),
    REDIS_URL: z.string().min(1).default('redis://localhost:6379'),
    RABBITMQ_URL: z.string().min(1).default('amqp://guest:guest@localhost:5672'),
    RABBITMQ_EXCHANGE: z.string().min(1).default('live.events'),
    DATABASE_ENABLED: booleanFromEnv.default(false),
    DATABASE_URL: z
      .string()
      .optional()
      .transform((val) => {
        if (val === undefined) {
          return undefined;
        }
        const trimmed = val.trim();
        return trimmed.length > 0 ? trimmed : undefined;
      }),
    MANUAL_TEST_MODE: booleanFromEnv.optional(),
    PRESENCE_LEASE_TTL_MS: z.coerce.number().int().min(200).default(15_000),
    PRESENCE_HEARTBEAT_INTERVAL_MS: z.coerce
      .number()
      .int()
      .min(50)
      .default(5_000),
    PRESENCE_RECONCILE_INTERVAL_MS: z.coerce
      .number()
      .int()
      .min(50)
      .default(3_000),
    RABBITMQ_PUBLISH_MAX_RETRIES: z.coerce.number().int().min(0).default(5),
    RABBITMQ_PUBLISH_BASE_DELAY_MS: z.coerce.number().int().min(25).default(250),
    RABBITMQ_MAX_BUFFER_SIZE: z.coerce.number().int().min(10).default(5_000),
  })
  .superRefine((data, ctx) => {
    if (data.DATABASE_ENABLED && !data.DATABASE_URL) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: ['DATABASE_URL'],
        message: 'DATABASE_URL is required when DATABASE_ENABLED=true',
      });
    }
  });

export interface AppConfig {
  readonly nodeEnv: 'development' | 'test' | 'production';
  readonly port: number;
  readonly redisUrl: string;
  readonly rabbitmqUrl: string;
  readonly rabbitmqExchange: string;
  readonly databaseEnabled: boolean;
  readonly databaseUrl: string | undefined;
  readonly manualTestMode: boolean;
  readonly simulatedIdentityEnabled: boolean;
  readonly presenceLeaseTtlMs: number;
  readonly presenceHeartbeatIntervalMs: number;
  readonly presenceReconcileIntervalMs: number;
  readonly rabbitmqPublishMaxRetries: number;
  readonly rabbitmqPublishBaseDelayMs: number;
  readonly rabbitmqMaxBufferSize: number;
}

export const APP_CONFIG = Symbol('APP_CONFIG');

export function loadAppConfig(
  rawEnv: Record<string, unknown> = process.env,
): AppConfig {
  const parsed = EnvSchema.parse(rawEnv);
  const isNonProduction = parsed.NODE_ENV !== 'production';
  const manualTestFlag = parsed.MANUAL_TEST_MODE ?? isNonProduction;
  const enabledInDevOrTest = isNonProduction && manualTestFlag;

  return {
    nodeEnv: parsed.NODE_ENV,
    port: parsed.PORT,
    redisUrl: parsed.REDIS_URL,
    rabbitmqUrl: parsed.RABBITMQ_URL,
    rabbitmqExchange: parsed.RABBITMQ_EXCHANGE,
    databaseEnabled: parsed.DATABASE_ENABLED,
    databaseUrl: parsed.DATABASE_URL,
    manualTestMode: enabledInDevOrTest,
    simulatedIdentityEnabled: enabledInDevOrTest,
    presenceLeaseTtlMs: parsed.PRESENCE_LEASE_TTL_MS,
    presenceHeartbeatIntervalMs: parsed.PRESENCE_HEARTBEAT_INTERVAL_MS,
    presenceReconcileIntervalMs: parsed.PRESENCE_RECONCILE_INTERVAL_MS,
    rabbitmqPublishMaxRetries: parsed.RABBITMQ_PUBLISH_MAX_RETRIES,
    rabbitmqPublishBaseDelayMs: parsed.RABBITMQ_PUBLISH_BASE_DELAY_MS,
    rabbitmqMaxBufferSize: parsed.RABBITMQ_MAX_BUFFER_SIZE,
  };
}
