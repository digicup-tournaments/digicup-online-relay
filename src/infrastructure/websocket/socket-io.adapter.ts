import { INestApplicationContext } from '@nestjs/common';
import { IoAdapter } from '@nestjs/platform-socket.io';
import { Server, ServerOptions } from 'socket.io';

export class SocketIoAdapter extends IoAdapter {
  public constructor(app: INestApplicationContext) {
    super(app);
  }

  public override createIOServer(
    port: number,
    options?: ServerOptions,
  ): Server {
    const serverOptions: Partial<ServerOptions> = {
      ...options,
      pingInterval: 10_000,
      pingTimeout: 5_000,
      cors: {
        origin: true,
        credentials: true,
      },
    };

    return super.createIOServer(port, serverOptions as ServerOptions) as Server;
  }
}
