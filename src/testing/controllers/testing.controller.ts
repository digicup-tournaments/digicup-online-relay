import { readFileSync, existsSync } from 'node:fs';
import { resolve } from 'node:path';
import {
  BadRequestException,
  Controller,
  Get,
  Header,
  Inject,
  Logger,
  NotFoundException,
  OnModuleDestroy,
  OnModuleInit,
  Param,
} from '@nestjs/common';
import {
  OnGatewayConnection,
  OnGatewayInit,
  WebSocketGateway,
  WebSocketServer,
} from '@nestjs/websockets';
import { Namespace, Server, Socket } from 'socket.io';
import {
  APP_CONFIG,
  AppConfig,
} from '../../infrastructure/config/env.config';
import { PresenceService } from '../../modules/presence/application/services/presence.service';
import { normalizeAndValidateUserId } from '../../modules/presence/domain/entities/user-presence.entity';
import { InvalidUserIdError } from '../../shared/errors/domain.errors';

function loadViewTemplate(filename: string): string {
  const candidates = [
    resolve(__dirname, '../views', filename),
    resolve(process.cwd(), 'src/testing/views', filename),
    resolve(process.cwd(), 'dist/testing/views', filename),
  ];

  for (const candidate of candidates) {
    if (existsSync(candidate)) {
      return readFileSync(candidate, 'utf8');
    }
  }

  throw new Error(`Testing view template "${filename}" not found`);
}

function escapeJsonForInlineScript(value: unknown): string {
  return JSON.stringify(value)
    .replace(/</g, '\\u003c')
    .replace(/>/g, '\\u003e')
    .replace(/&/g, '\\u0026');
}

function escapeHtmlText(value: string): string {
  return value
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

@Controller('liveserver')
export class TestingController {
  private readonly serverHtmlTemplate = loadViewTemplate('server.html');
  private readonly clientHtmlTemplate = loadViewTemplate('client.html');

  public constructor(
    @Inject(PresenceService) private readonly presenceService: PresenceService,
    @Inject(APP_CONFIG) private readonly config: AppConfig,
  ) {}

  @Get('overview')
  @Header('Content-Type', 'text/html; charset=utf-8')
  @Header('Cache-Control', 'no-store')
  public async renderServerDashboard(): Promise<string> {
    this.assertManualTestingAllowed();

    const snapshot = await this.presenceService.getPresenceSnapshot();
    return this.serverHtmlTemplate.replace(
      '__INITIAL_SNAPSHOT_JSON__',
      escapeJsonForInlineScript(snapshot),
    );
  }

  @Get('client/:id')
  @Header('Content-Type', 'text/html; charset=utf-8')
  @Header('Cache-Control', 'no-store')
  public renderSimulatedClient(@Param('id') rawId: string): string {
    this.assertManualTestingAllowed();

    let userId: string;
    try {
      userId = normalizeAndValidateUserId(rawId);
    } catch (error) {
      throw new BadRequestException(
        error instanceof InvalidUserIdError ? error.message : 'Invalid user ID',
      );
    }

    return this.clientHtmlTemplate
      .replace('__USER_ID_TITLE__', escapeHtmlText(userId))
      .replace('__CLIENT_USER_ID_JSON__', escapeJsonForInlineScript(userId));
  }

  private assertManualTestingAllowed(): void {
    if (!this.config.manualTestMode) {
      throw new NotFoundException();
    }
  }
}

@WebSocketGateway({
  namespace: '/dashboard',
  cors: {
    origin: true,
    credentials: true,
  },
})
export class TestingDashboardGateway
  implements OnGatewayInit, OnGatewayConnection, OnModuleInit, OnModuleDestroy
{
  private readonly logger = new Logger(TestingDashboardGateway.name);

  @WebSocketServer()
  private server!: Namespace | Server;

  private unsubscribeStateChanges: (() => void) | null = null;
  private broadcastScheduled = false;

  public constructor(
    @Inject(PresenceService) private readonly presenceService: PresenceService,
    @Inject(APP_CONFIG) private readonly config: AppConfig,
  ) {}

  public onModuleInit(): void {
    this.unsubscribeStateChanges = this.presenceService.onStateChanged(() => {
      this.scheduleDashboardBroadcast();
    });
  }

  public onModuleDestroy(): void {
    if (this.unsubscribeStateChanges) {
      this.unsubscribeStateChanges();
      this.unsubscribeStateChanges = null;
    }
  }

  public afterInit(server: Server | Namespace): void {
    const dashboardNs: Namespace =
      'of' in server ? server.of('/dashboard') : server;

    dashboardNs.use((_socket: Socket, next: (err?: Error) => void) => {
      if (!this.config.manualTestMode) {
        next(new Error('Manual testing dashboard is disabled'));
        return;
      }
      next();
    });
  }

  public async handleConnection(client: Socket): Promise<void> {
    if (!this.config.manualTestMode) {
      client.disconnect(true);
      return;
    }

    try {
      const snapshot = await this.presenceService.getPresenceSnapshot();
      client.emit('dashboard:snapshot', snapshot);
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger.error(`Failed to send initial dashboard snapshot: ${msg}`);
    }
  }

  private scheduleDashboardBroadcast(): void {
    if (!this.config.manualTestMode || this.broadcastScheduled) {
      return;
    }

    this.broadcastScheduled = true;
    queueMicrotask(() => {
      this.broadcastScheduled = false;
      void this.emitSnapshotToAllDashboards();
    });
  }

  private async emitSnapshotToAllDashboards(): Promise<void> {
    if (!this.server) {
      return;
    }

    try {
      const snapshot = await this.presenceService.getPresenceSnapshot();
      this.server.emit('dashboard:snapshot', snapshot);
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger.error(`Failed to broadcast dashboard snapshot: ${msg}`);
    }
  }
}
