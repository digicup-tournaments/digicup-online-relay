import {
  Controller,
  Get,
  HttpStatus,
  Inject,
  Res,
} from '@nestjs/common';
import { Response } from 'express';
import { DatabaseClient } from '../database/database.module';
import {
  RABBITMQ_PUBLISHER,
  RabbitMqPublisherPort,
} from '../rabbitmq/rabbitmq-publisher.interface';
import {
  REDIS_CLIENT,
  RedisClientPort,
} from '../redis/redis-client.interface';

@Controller(['liveserver/health', 'health'])
export class HealthController {
  public constructor(
    @Inject(REDIS_CLIENT) private readonly redis: RedisClientPort,
    @Inject(RABBITMQ_PUBLISHER)
    private readonly rabbitmq: RabbitMqPublisherPort,
    @Inject(DatabaseClient) private readonly database: DatabaseClient,
  ) {}

  @Get()
  public async getHealth(@Res() res: Response): Promise<void> {
    const postgresEnabled = this.database.isEnabled();
    const [redisUp, postgresUp] = await Promise.all([
      this.redis.ping(),
      postgresEnabled ? this.database.ping() : Promise.resolve(true),
    ]);
    const rabbitmqUp = this.rabbitmq.isConnected();

    // Redis is authoritative for presence; temporary RabbitMQ outage (or Postgres when enabled) degrades without taking presence offline
    const status = !redisUp
      ? 'unhealthy'
      : rabbitmqUp && (!postgresEnabled || postgresUp)
        ? 'ok'
        : 'degraded';

    const httpStatus = redisUp
      ? HttpStatus.OK
      : HttpStatus.SERVICE_UNAVAILABLE;

    res.status(httpStatus).json({
      status,
      timestamp: new Date().toISOString(),
      dependencies: {
        redis: redisUp ? 'up' : 'down',
        rabbitmq: rabbitmqUp ? 'up' : 'down',
        postgres: !postgresEnabled ? 'disabled' : postgresUp ? 'up' : 'down',
      },
    });
  }
}
