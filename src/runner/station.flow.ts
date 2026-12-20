import { StationFlowDeps, StationJobLog, StationJobResult } from './runner.types';
import { Ticket } from '../integrations/forge-api/forge-api.client';
import { TicketRequest, TicketWaitOptions } from './ticket-check';
import { BlockedBy, waitingGauge } from './runner.metrics';
import { StationRequested } from './station.message';
import { StationFlow } from './station.consumer';
import { logger } from '../helpers/logger';
import { WaitOptions } from './capacity';
import { defaultSleep } from './sleep';

// NOTE: the run's fields, since a cut or sanitized Job name cannot be matched to a ticket.
function jobLog(
  { run_id: runId, ticket_id: ticketId, ticket_key: ticket, station, attempt }: StationRequested,
  requestId: string,
  { name: job, created }: StationJobResult,
): StationJobLog {
  const log: StationJobLog = { job, created, runId, ticketId, ticket, station, attempt, requestId };

  return log;
}

async function hasBudget(
  { budgetCheck }: StationFlowDeps,
  request: TicketRequest,
  signal: AbortSignal,
): Promise<boolean> {
  // NOTE: RUNNER_BUDGET_CHECK_ENABLED is off, so there is no budget to wait on.
  if (!budgetCheck) return true;

  const allowed: boolean = await budgetCheck.isAllowed(request, signal);

  return allowed;
}

// NOTE: it counts as waiting on the budget only while it sleeps, not during the ticket re-check.
async function sleepOnBudget(
  { retryIntervalMs, sleepFn = defaultSleep }: StationFlowDeps,
  signal: AbortSignal,
): Promise<void> {
  const labels: { blocked_by: BlockedBy } = { blocked_by: 'budget' };

  waitingGauge.inc(labels);

  try {
    await sleepFn(retryIntervalMs, signal);
  } finally {
    waitingGauge.dec(labels);
  }
}

// NOTE: after each budget wait the ticket is checked again, since it may be gone by then.
async function validate(
  deps: StationFlowDeps,
  request: TicketRequest,
  signal: AbortSignal,
): Promise<Ticket | undefined> {
  const ticketWait: TicketWaitOptions = { signal };

  for (;;) {
    const found: Ticket | undefined = await deps.ticketCheck.waitForTicket(request, ticketWait);

    // NOTE: TicketCheck logged the missing ticket or invalid id; commit with no Job.
    if (!found) return undefined;

    const allowed: boolean = await hasBudget(deps, request, signal);

    if (allowed) return found;

    await sleepOnBudget(deps, signal);
    // NOTE: a sleep that ends as the signal fires must not check the ticket again.
    signal.throwIfAborted();
  }
}

// NOTE: resolving commits the offset: only once the run's Job exists, or the ticket is gone.
export function createStationFlow(deps: StationFlowDeps): StationFlow {
  const { capacity, jobCreator }: StationFlowDeps = deps;

  return async (message, { requestId, signal }) => {
    const request: TicketRequest = { ticketId: message.ticket_id, requestId };
    const capacityWait: WaitOptions = { signal };
    const found: Ticket | undefined = await validate(deps, request, signal);

    if (!found) return;

    await capacity.waitForCapacity(capacityWait);
    // NOTE: an abort that lands as the gate admits must not start a worker no one will commit.
    signal.throwIfAborted();

    const result: StationJobResult = await jobCreator.createForStation(message);
    const log: StationJobLog = jobLog(message, requestId, result);

    logger.info(log, 'Worker Job exists');
  };
}
