import { setTimeout } from 'timers/promises';
import { logger } from './logger';
import { exit } from './utils';
import { Server } from 'http';

export type Client = {
  shutdownPriority: number;
  close(): Promise<void> | void;
};

interface Options {
  server: Server;
  events: string[];
  clients: Client[];
  forceShutdownTimeout?: number;
  shutdownDelay?: number;
}

let inProgress: boolean = false;
// Set by register(), so a failure can start the same shutdown a signal does.
let registered: Options | undefined;
// 1 once a failure, not a signal, started the shutdown.
let exitCode: number = 0;

/**
 * Last-resort handler for the two fire-and-forget entry points below. Both own an `exit()` call,
 * so a rejection that escapes them would leave the process alive holding open connections until
 * the orchestrator SIGKILLs it — the exact failure graceful shutdown exists to prevent.
 */
function exitOnShutdownFailure(err: unknown): void {
  logger.error({ err }, 'Graceful shutdown failed; forcing exit...');

  exit(1);
}

export function register(opts: Options): void {
  logger.info(`Setting graceful shutdown...`);
  registered = opts;

  opts.events.forEach((event: string): void => {
    process.on(event.toUpperCase(), (): void => {
      logger.info(`Server received an '${event}' event...`);

      shutdown(opts).catch(exitOnShutdownFailure);
    });
  });
}

/**
 * Stops the process after a failure it cannot recover from (e.g. a Kafka consumer kafkajs will not
 * restart): the registered graceful shutdown, so the other clients and the HTTP server close too,
 * then exit 1. Before register() it exits 1 at once. A shutdown already running owns the exit.
 */
export function shutdownOnFailure(reason: string): void {
  if (inProgress) {
    logger.info({ reason }, 'Graceful shutdown already in progress; it will exit');

    return;
  }

  exitCode = 1;

  if (!registered) {
    logger.error({ reason }, 'Unrecoverable failure before graceful shutdown was set; exiting...');
    exit(1);

    return;
  }

  logger.error({ reason }, 'Unrecoverable failure; shutting down...');
  shutdown(registered).catch(exitOnShutdownFailure);
}

export async function shutdown(opts: Options): Promise<void> {
  if (inProgress) {
    logger.info(`Graceful shutdown already in progress...`);

    return;
  }

  inProgress = true;

  const { server, forceShutdownTimeout, shutdownDelay, clients } = opts;

  logger.info(`Starting graceful shutdown...`);
  logger.info(`Waiting ${shutdownDelay}ms before shutdown...`);

  await setTimeout(shutdownDelay);

  logger.info('Closing the HTTP server...');

  // Cancels the force-shutdown backstop, so clients aren't closed by both paths.
  const forceShutdown: AbortController = new AbortController();

  /*
    Stops the server from accepting new connections and keeps existing connections.
    This function is asynchronous, the server is finally closed when all connections are ended and
    the server emits a 'close' event. The callback runs once the 'close' event occurs.
   */
  server.close((err: Error | undefined): void => {
    forceShutdown.abort();

    onServerClosed(err, clients).catch(exitOnShutdownFailure);
  });

  await forceCloseAfterTimeout(forceShutdownTimeout, clients, forceShutdown.signal);
}

// Backstop: if the server hasn't closed within the timeout, close clients and force-exit.
async function forceCloseAfterTimeout(
  forceShutdownTimeout: number | undefined,
  clients: Client[],
  signal: AbortSignal,
): Promise<void> {
  logger.info(
    `Waiting ${forceShutdownTimeout}ms for the HTTP server to close, before forcing shutdown...`,
  );

  try {
    await setTimeout(forceShutdownTimeout, undefined, { signal });
  } catch {
    // Aborted: the HTTP server closed in time and owns the shutdown from here.
    return;
  }

  logger.error(`Server did not close on time, forcing shutdown...`);
  await closeClients(clients);
  logger.error(`Graceful shutdown has finished with errors...`);

  exit(1);
}

async function onServerClosed(err: Error | undefined, clients: Client[]): Promise<void> {
  if (err !== undefined) {
    logger.error({ err }, 'Failed to close HTTP server...');
    await closeClients(clients);

    exit(1);
    return;
  }

  logger.info(`HTTP server closed...`);
  await closeClients(clients);
  logger.info(`Graceful shutdown has finished successfully...`);

  exit(exitCode);
}

export async function closeClients(clients: Client[] = []): Promise<void> {
  if (!clients.length) return;

  logger.info(`Closing clients...`);

  // Sort clients by shutdownPriority ascending (1 = highest priority)
  const sortedClients: Client[] = sortClientsByShutdownPriority(clients);

  for (const client of sortedClients) {
    try {
      // Sequential on purpose: clients must close in priority order, not in parallel.
      await client.close();
    } catch (err) {
      logger.error({ err }, `Failed to close client...`);
    }
  }
}

export function sortClientsByShutdownPriority(clients: Client[]): Client[] {
  return [...clients].toSorted(
    (clientA: Client, clientB: Client) => clientA.shutdownPriority - clientB.shutdownPriority,
  );
}
