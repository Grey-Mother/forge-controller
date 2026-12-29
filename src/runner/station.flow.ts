import { StationFlowDeps, StationJobLog, StationJobResult, RunRequest } from './runner.types';
import { Ticket } from '../integrations/forge-api/forge-api.client';
import { TicketRequest, TicketWaitOptions } from './ticket-check';
import { isOnAiPlan, StationRequested } from './station.message';
import { WaitingLabels, waitingGauge } from './runner.metrics';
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

// NOTE: the budget counts LiteLLM cost only.
async function hasBudget(
  { budgetCheck }: StationFlowDeps,
  message: StationRequested,
  request: TicketRequest,
  signal: AbortSignal,
): Promise<boolean> {
  if (!budgetCheck || isOnAiPlan(message)) return true;

  const allowed: boolean = await budgetCheck.isAllowed(request, signal);

  return allowed;
}

// NOTE: it counts as waiting on the budget only while it sleeps, not during the ticket re-check.
async function sleepOnBudget(
  { retryIntervalMs, sleepFn = defaultSleep }: StationFlowDeps,
  signal: AbortSignal,
): Promise<void> {
  const labels: WaitingLabels = { blocked_by: 'budget' };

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
  message: StationRequested,
  request: TicketRequest,
  signal: AbortSignal,
): Promise<Ticket | undefined> {
  const ticketWait: TicketWaitOptions = { signal };

  for (;;) {
    const found: Ticket | undefined = await deps.ticketCheck.waitForTicket(request, ticketWait);

    // NOTE: TicketCheck logged the missing ticket or invalid id; commit with no Job.
    if (!found) return undefined;

    const allowed: boolean = await hasBudget(deps, message, request, signal);

    if (allowed) return found;

    await sleepOnBudget(deps, signal);
  }
}

// NOTE: an ended run's Job is deleted at both checks: a restart after the create may have left one.
async function isRunOpen(
  { runCheck, jobs }: StationFlowDeps,
  request: RunRequest,
  signal: AbortSignal,
): Promise<boolean> {
  const open: boolean = await runCheck.isOpen(request, signal);

  if (open) return true;

  const deleted: string[] = await jobs.deleteRunning(request.runId);

  logger.info({ ...request, jobs: deleted }, 'Run has ended; no worker Job is left running');

  return false;
}

// NOTE: resolving commits the offset: only once the run's Job exists, or the ticket is gone or the run ended.
export function createStationFlow(deps: StationFlowDeps): StationFlow {
  const { capacity, jobCreator }: StationFlowDeps = deps;

  return async (message, { requestId, signal }) => {
    const request: TicketRequest = { ticketId: message.ticket_id, requestId };
    const capacityWait: WaitOptions = { signal };
    const found: Ticket | undefined = await validate(deps, message, request, signal);

    if (!found) return;

    await capacity.waitForCapacity(capacityWait);

    const run: RunRequest = { ...request, runId: message.run_id };
    const open: boolean = await isRunOpen(deps, run, signal);

    if (!open) return;

    // NOTE: an abort that lands as the run check answers must not start a worker no one will commit.
    signal.throwIfAborted();

    const result: StationJobResult = await jobCreator.createForStation(message);
    const log: StationJobLog = jobLog(message, requestId, result);

    logger.info(log, 'Worker Job exists');

    // NOTE: a stop handled before the create found no Job, so only this check can remove the new one.
    await isRunOpen(deps, run, signal);
  };
}
