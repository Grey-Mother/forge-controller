import type * as GracefulShutdown from '../../src/helpers/graceful-shutdown';
import { Client } from '../../src/helpers/graceful-shutdown';
import { exit } from '../../src/helpers/utils';
import { Server } from 'http';
import { vi } from 'vitest';

vi.mock('../../src/helpers/utils', () => ({ exit: vi.fn() }));
// logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
vi.mock('../../src/helpers/logger', () => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

// The module keeps its shutdown state; each test gets a fresh copy.
async function load(): Promise<typeof GracefulShutdown> {
  vi.resetModules();

  return vi.importActual<typeof GracefulShutdown>('../../src/helpers/graceful-shutdown');
}

// A server that closes immediately, like one with no open connections.
const closingServer = (): Server =>
  ({ close: (cb: (err?: Error) => void) => setTimeout(cb, 0) }) as unknown as Server;

const settle = (): Promise<unknown> => new Promise((resolve) => setTimeout(resolve, 100));

beforeEach(function () {
  vi.clearAllMocks();
});

describe('When the HTTP server closes before the force-shutdown timeout', function () {
  it('should close each client exactly once', async function () {
    const { shutdown } = await load();
    const client: Client = { shutdownPriority: 1, close: vi.fn() };
    // Closes immediately, like a server with no open connections.
    const server = {
      close: (cb: (err?: Error) => void) => setTimeout(cb, 0),
    } as unknown as Server;

    await shutdown({
      server,
      clients: [client],
      events: [],
      shutdownDelay: 0,
      forceShutdownTimeout: 50,
    });

    await settle();

    expect(client.close).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledWith(0);
  });
});

describe('shutdownOnFailure', function () {
  it('should exit 1 at once before graceful shutdown is registered', async function () {
    const { shutdownOnFailure } = await load();

    shutdownOnFailure('consumer crashed');

    expect(exit).toHaveBeenCalledWith(1);
  });

  it('should close the clients and the server, then exit 1', async function () {
    const { register, shutdownOnFailure } = await load();
    const client: Client = { shutdownPriority: 1, close: vi.fn() };
    const server = closingServer();
    const close = vi.spyOn(server, 'close');

    register({ server, clients: [client], events: [], shutdownDelay: 0, forceShutdownTimeout: 50 });
    shutdownOnFailure('consumer crashed');
    await settle();

    expect(close).toHaveBeenCalled();
    expect(client.close).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledWith(1);
  });

  it('should leave the exit to a shutdown already in progress', async function () {
    const { register, shutdown, shutdownOnFailure } = await load();
    const client: Client = { shutdownPriority: 1, close: vi.fn() };
    const opts = {
      server: closingServer(),
      clients: [client],
      events: [],
      shutdownDelay: 0,
      forceShutdownTimeout: 50,
    };

    register(opts);
    const signalled = shutdown(opts);
    shutdownOnFailure('consumer crashed during shutdown');
    await signalled;
    await settle();

    expect(client.close).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledWith(0);
  });
});
