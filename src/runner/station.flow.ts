import { TicketCheck } from './ticket-check';
import { StationFlow } from './station.consumer';
import { waitingGauge } from './runner.metrics';
import { logger } from '../helpers/logger';
import { abortReason } from '../helpers/abort';

// Settles only when the signal fires, rejecting with its reason.
function untilAborted(signal: AbortSignal): Promise<never> {
  return new Promise<never>((_resolve, reject) => {
    if (signal.aborted) {
      reject(abortReason(signal));

      return;
    }

    signal.addEventListener('abort', () => reject(abortReason(signal)), { once: true });
  });
}

/**
 * The flow wired at boot so far: validation step 2 (GM-013). A missing or invalid ticket resolves,
 * so the message is committed with no Job.
 *
 * A found ticket would go on to the concurrency flow and Job creation (GM-015, GM-016), which do
 * not exist yet. Until they do, the message is held uncommitted, heartbeating, until shutdown or a
 * rebalance, and is redelivered afterwards. Nothing is dropped. While it waits it is counted on
 * forge_runner_waiting{blocked_by="job_creation"}.
 */
export function createStationFlow(ticketCheck: Pick<TicketCheck, 'waitForTicket'>): StationFlow {
  return async (
    { run_id: runId, ticket_id: ticketId, ticket_key: ticket, station, attempt },
    { requestId, signal },
  ) => {
    const found = await ticketCheck.waitForTicket({ ticketId, requestId }, { signal });

    // Missing ticket or invalid id: TicketCheck logged it; the message ends here.
    if (!found) return;

    logger.warn(
      { runId, ticketId, ticket, station, attempt, requestId },
      'Ticket found, but Job creation is not built yet (GM-016); holding the message uncommitted',
    );

    waitingGauge.inc({ blocked_by: 'job_creation' });

    try {
      await untilAborted(signal);
    } finally {
      waitingGauge.dec({ blocked_by: 'job_creation' });
    }
  };
}
