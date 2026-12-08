import { TicketCheck } from './ticket-check';
import { StationFlow } from './station.consumer';
import { logger } from '../helpers/logger';

// Settles only when the signal fires, rejecting with its reason.
function untilAborted(signal: AbortSignal): Promise<never> {
  return new Promise<never>((_resolve, reject) => {
    if (signal.aborted) {
      reject(signal.reason);

      return;
    }

    signal.addEventListener('abort', () => reject(signal.reason), { once: true });
  });
}

/**
 * The flow wired at boot so far: validation step 2 (GM-013). A missing or invalid ticket resolves,
 * so the message is committed with no Job.
 *
 * A found ticket would go on to the concurrency flow and Job creation (GM-015, GM-016), which do
 * not exist yet. Until they do, the message is held uncommitted, heartbeating, until shutdown or a
 * rebalance, and is redelivered afterwards. Nothing is dropped.
 */
export function createStationFlow(ticketCheck: Pick<TicketCheck, 'waitForTicket'>): StationFlow {
  return async ({ ticket, station, attempt }, { requestId, signal }) => {
    const lookup = await ticketCheck.waitForTicket({ ticket, requestId }, { signal });

    // not_found or invalid: TicketCheck logged (and counted) it; the message ends here.
    if (lookup !== 'found') return;

    logger.warn(
      { ticket, station, attempt, requestId },
      'Ticket found, but Job creation is not built yet (GM-016); holding the message uncommitted',
    );

    await untilAborted(signal);
  };
}
