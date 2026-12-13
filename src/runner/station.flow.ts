import { StationFlowDeps, StationJobLog, StationJobResult } from './runner.types';
import { Ticket } from '../integrations/forge-api/forge-api.client';
import { TicketRequest, TicketWaitOptions } from './ticket-check';
import { StationRequested } from './station.message';
import { StationFlow } from './station.consumer';
import { logger } from '../helpers/logger';
import { WaitOptions } from './capacity';

// NOTE: the run's fields, since a cut or sanitized Job name cannot be matched to a ticket.
function jobLog(
  { run_id: runId, ticket_id: ticketId, ticket_key: ticket, station, attempt }: StationRequested,
  requestId: string,
  { name: job, created }: StationJobResult,
): StationJobLog {
  const log: StationJobLog = { job, created, runId, ticketId, ticket, station, attempt, requestId };

  return log;
}

// NOTE: resolving commits the offset: only once the run's Job exists, or the ticket is gone.
export function createStationFlow({
  ticketCheck,
  capacity,
  jobCreator,
}: StationFlowDeps): StationFlow {
  return async (message, { requestId, signal }) => {
    const request: TicketRequest = { ticketId: message.ticket_id, requestId };
    const ticketWait: TicketWaitOptions = { signal };
    const capacityWait: WaitOptions = { signal };
    const found: Ticket | undefined = await ticketCheck.waitForTicket(request, ticketWait);

    // NOTE: TicketCheck logged the missing ticket or invalid id; commit with no Job.
    if (!found) return;

    await capacity.waitForCapacity(capacityWait);
    // NOTE: an abort that lands as the gate admits must not start a worker no one will commit.
    signal.throwIfAborted();

    const result: StationJobResult = await jobCreator.createForStation(message);
    const log: StationJobLog = jobLog(message, requestId, result);

    logger.info(log, 'Worker Job exists; committing the request');
  };
}
