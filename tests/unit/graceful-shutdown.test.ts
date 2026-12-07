import { shutdown, Client } from '../../src/helpers/graceful-shutdown';
import { Server } from 'http';
import { vi } from 'vitest';

vi.mock('../../src/helpers/utils', () => ({ exit: vi.fn() }));
// logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
vi.mock('../../src/helpers/logger', () => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

describe('When the HTTP server closes before the force-shutdown timeout', function () {
  it('should close each client exactly once', async function () {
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

    await new Promise((resolve) => setTimeout(resolve, 100));

    expect(client.close).toHaveBeenCalledTimes(1);
  });
});
