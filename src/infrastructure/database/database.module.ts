import {
  Global,
  Inject,
  Injectable,
  Logger,
  Module,
  OnModuleDestroy,
} from '@nestjs/common';
import { sql } from 'drizzle-orm';
import { drizzle, NodePgDatabase } from 'drizzle-orm/node-postgres';
import { Pool } from 'pg';
import { APP_CONFIG, AppConfig } from '../config/env.config';
import * as schema from './schema';

export const DRIZZLE_DB = Symbol('DRIZZLE_DB');

@Injectable()
export class DatabaseClient implements OnModuleDestroy {
  private readonly logger = new Logger(DatabaseClient.name);
  private readonly enabled: boolean;
  public readonly pool: Pool | null;
  public readonly db: NodePgDatabase<typeof schema> | null;

  public constructor(@Inject(APP_CONFIG) config: AppConfig) {
    this.enabled = config.databaseEnabled;

    if (!this.enabled) {
      this.pool = null;
      this.db = null;
      this.logger.log(
        'PostgreSQL disabled (DATABASE_ENABLED=false); skipping connection pool initialization',
      );
      return;
    }

    if (!config.databaseUrl) {
      throw new Error('DATABASE_URL is required when DATABASE_ENABLED=true');
    }

    this.pool = new Pool({
      connectionString: config.databaseUrl,
      max: 10,
      idleTimeoutMillis: 30_000,
      connectionTimeoutMillis: 5_000,
    });

    this.pool.on('error', (error) => {
      this.logger.error(`Unexpected PostgreSQL pool error: ${error.message}`);
    });

    this.db = drizzle(this.pool, { schema });
  }

  public isEnabled(): boolean {
    return this.enabled;
  }

  public async ping(): Promise<boolean> {
    if (!this.enabled || !this.db) {
      return false;
    }

    try {
      await this.db.execute(sql`SELECT 1`);
      return true;
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      this.logger.warn(`PostgreSQL health ping failed: ${message}`);
      return false;
    }
  }

  public async onModuleDestroy(): Promise<void> {
    if (this.pool) {
      await this.pool.end();
    }
  }
}

@Global()
@Module({
  providers: [
    DatabaseClient,
    {
      provide: DRIZZLE_DB,
      useFactory: (client: DatabaseClient) => client.db,
      inject: [DatabaseClient],
    },
  ],
  exports: [DatabaseClient, DRIZZLE_DB],
})
export class DatabaseModule {}
