import { DynamicModule, Global, Module } from '@nestjs/common';
import {
  APP_CONFIG,
  AppConfig,
  loadAppConfig,
} from './infrastructure/config/env.config';
import { DatabaseModule } from './infrastructure/database/database.module';
import { HealthController } from './infrastructure/health/health.controller';
import { RabbitMqModule } from './infrastructure/rabbitmq/rabbitmq.module';
import { RedisModule } from './infrastructure/redis/redis.module';
import { PresenceModule } from './modules/presence/presence.module';
import {
  TestingController,
  TestingDashboardGateway,
} from './testing/controllers/testing.controller';

@Global()
@Module({})
class AppConfigModule {
  public static register(config: AppConfig): DynamicModule {
    return {
      module: AppConfigModule,
      providers: [
        {
          provide: APP_CONFIG,
          useValue: config,
        },
      ],
      exports: [APP_CONFIG],
    };
  }
}

@Module({})
export class AppModule {
  public static register(configOverrides?: Partial<AppConfig>): DynamicModule {
    const baseConfig = loadAppConfig();
    const resolvedConfig: AppConfig = {
      ...baseConfig,
      ...configOverrides,
    };

    const controllers = resolvedConfig.manualTestMode
      ? [HealthController, TestingController]
      : [HealthController];

    const providers = resolvedConfig.manualTestMode
      ? [TestingDashboardGateway]
      : [];

    return {
      module: AppModule,
      imports: [
        AppConfigModule.register(resolvedConfig),
        DatabaseModule,
        RedisModule,
        RabbitMqModule,
        PresenceModule,
      ],
      controllers,
      providers,
    };
  }
}
