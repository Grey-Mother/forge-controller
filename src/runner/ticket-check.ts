import { ticketsNotFoundCounter, waitingGauge } from './runner.metrics';
import { ForgeApiClient, TicketLookup } from '../integrations/forge-api/forge-api.client';
import { defaultSleep, Sleep } from './sleep';
import { logger } from '../helpers/logger';

export interface TicketCheckConfig {
  retryIntervalMs: number;
}

export interface TicketRequest {
  ticket: string;
  // Sent to forge-api as X-Request-Id and logged, e.g. the message's topic-partition-offset.
  requestId: string;
}

export interface TicketWaitOptions {
  // Aborts the wait (shutdown, rebalance). The pending sleep rejects with an AbortError.
  signal?: AbortSignal;
  // Runs before every sleep, e.g. to heartbeat Kafka so the held message is not redelivered.
  onWait?: () => Promise<void> | void;
}

/**
 * Validation step 2 from the design: does the ticket the message names exist in forge-api?
 *
 * - `found`: go on to the next check.
 * - `not_found`: the message ends here. It is logged and counted; the caller commits it and
 *   creates no Job.
 * - `invalid`: the key cannot name a ticket (empty, `.`, `..`); forge-api is not asked. Dropped
 *   like `not_found`, but logged as a bad message and not counted as a missing ticket.
 * - No answer: sleep retry_interval and ask again; nothing is committed meanwhile.
 */
export class TicketCheck {
  constructor(
    private readonly forgeApi: Pick<ForgeApiClient, 'getTicket'>,
    private readonly config: TicketCheckConfig,
    private readonly sleepFn: Sleep = defaultSleep,
  ) {}

  async waitForTicket(
    { ticket, requestId }: TicketRequest,
    { signal, onWait }: TicketWaitOptions = {},
  ): Promise<Exclude<TicketLookup, 'unavailable'>> {
    let waiting = false;

    try {
      for (;;) {
        signal?.throwIfAborted();

        const lookup = await this.forgeApi.getTicket(ticket, requestId, signal);

        if (lookup === 'found') return lookup;

        if (lookup === 'invalid') {
          logger.error({ ticket, requestId }, 'Invalid ticket key; dropping the request');

          return lookup;
        }

        if (lookup === 'not_found') {
          ticketsNotFoundCounter.inc();
          logger.warn({ ticket, requestId }, 'Ticket not found in forge-api; dropping the request');

          return lookup;
        }

        // A count, not a flag: several messages can wait at once (one per partition).
        if (!waiting) waitingGauge.inc({ blocked_by: 'forge_api' });
        waiting = true;

        logger.info(
          { ticket, requestId },
          `forge-api unavailable; retrying the ticket check in ${this.config.retryIntervalMs}ms`,
        );
        await onWait?.();
        await this.sleepFn(this.config.retryIntervalMs, signal);
      }
    } finally {
      if (waiting) waitingGauge.dec({ blocked_by: 'forge_api' });
    }
  }
}
