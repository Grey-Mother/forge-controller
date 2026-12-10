import { ticketsNotFoundCounter, waitingGauge } from './runner.metrics';
import {
  ForgeApiClient,
  ForgeApiError,
  InvalidTicketIdError,
  Ticket,
} from '../integrations/forge-api/forge-api.client';
import { DEFAULT_HEARTBEAT_INTERVAL_MS, Heartbeat, startHeartbeat } from './heartbeat';
import { defaultSleep, Sleep } from './sleep';
import { logger } from '../helpers/logger';

export interface TicketCheckConfig {
  retryIntervalMs: number;
}

export interface TicketRequest {
  // The ticket's UUID (forge-api's `id`), not its `GM-123` key.
  ticketId: string;
  // Sent to forge-api as X-Request-Id and logged, e.g. the message's topic-partition-offset.
  requestId: string;
}

export interface TicketWaitOptions {
  // Aborts the wait (shutdown, rebalance). The pending sleep rejects with an AbortError.
  signal?: AbortSignal;
  /*
    Called every heartbeatIntervalMs for the whole check, forge-api requests included (see
    startHeartbeat), so the held message is not redelivered. Rejections are logged.
   */
  heartbeat?: Heartbeat;
  heartbeatIntervalMs?: number;
}

/**
 * Validation step 2 from the design: does the ticket the message names exist in forge-api?
 *
 * - Found: resolves the ticket; go on to the next check.
 * - Missing (forge-api's 404): resolves `undefined`. It is logged and counted; the caller commits
 *   the message and creates no Job.
 * - Invalid id (not a UUID, so it cannot name a ticket; forge-api is not asked): resolves
 *   `undefined` too, logged as a bad message and not counted as a missing ticket.
 * - Any other error (forge-api gave no usable answer): sleep retry_interval and ask again; nothing
 *   is committed meanwhile.
 * - Aborted (`signal`): rejects with the signal's reason.
 */
export class TicketCheck {
  constructor(
    private readonly forgeApi: Pick<ForgeApiClient, 'getTicket'>,
    private readonly config: TicketCheckConfig,
    private readonly sleepFn: Sleep = defaultSleep,
  ) {}

  async waitForTicket(
    { ticketId, requestId }: TicketRequest,
    {
      signal,
      heartbeat,
      heartbeatIntervalMs = DEFAULT_HEARTBEAT_INTERVAL_MS,
    }: TicketWaitOptions = {},
  ): Promise<Ticket | undefined> {
    const stopHeartbeat = startHeartbeat(heartbeat, heartbeatIntervalMs, 'forge-api');
    let waiting = false;

    try {
      for (;;) {
        signal?.throwIfAborted();

        try {
          const ticket: Ticket | undefined = await this.forgeApi.getTicket(
            ticketId,
            requestId,
            signal,
          );

          if (!ticket) {
            ticketsNotFoundCounter.inc();
            logger.warn(
              { ticketId, requestId },
              'Ticket not found in forge-api; dropping the request',
            );
          }

          return ticket;
        } catch (err) {
          // Shutdown or a lost partition: stop, do not retry.
          signal?.throwIfAborted();

          if (err instanceof InvalidTicketIdError) {
            logger.error({ ticketId, requestId }, 'Invalid ticket id; dropping the request');

            return undefined;
          }

          // A ForgeApiError was logged by the client. Anything else is unexpected: log it here.
          // Either way, ask again later.
          if (!(err instanceof ForgeApiError))
            logger.error({ ticketId, requestId, err }, 'Ticket lookup failed unexpectedly');

          logger.info(
            { ticketId, requestId },
            `forge-api unavailable; retrying the ticket check in ${this.config.retryIntervalMs}ms`,
          );
        }

        // A count, not a flag: several messages can wait at once (one per partition).
        if (!waiting) waitingGauge.inc({ blocked_by: 'forge_api' });
        waiting = true;

        await this.sleepFn(this.config.retryIntervalMs, signal);
      }
    } finally {
      stopHeartbeat();
      if (waiting) waitingGauge.dec({ blocked_by: 'forge_api' });
    }
  }
}
