import 'reflect-metadata';
import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { NestExpressApplication } from '@nestjs/platform-express';
import { AppModule } from './app.module';
import { APP_CONFIG, AppConfig } from './infrastructure/config/env.config';
import { SocketIoAdapter } from './infrastructure/websocket/socket-io.adapter';

async function bootstrap(): Promise<void> {
  const logger = new Logger('Bootstrap');
  const app = await NestFactory.create<NestExpressApplication>(
    AppModule.register(),
  );

  app.useWebSocketAdapter(new SocketIoAdapter(app));
  app.enableShutdownHooks();

  const config = app.get<AppConfig>(APP_CONFIG);
  await app.listen(config.port, '0.0.0.0');

  logger.log(
    `LiveService listening on http://0.0.0.0:${config.port} [env=${config.nodeEnv}, manualTestMode=${config.manualTestMode}]`,
  );
}

void bootstrap();
