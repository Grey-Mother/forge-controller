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

// NOTE: a restart or a failed delete after the create may have left a Job of the ended run.
async function deleteLeftJobs({ jobs }: StationFlowDeps, request: RunRequest): Promise<void> {
  const deleted: string[] = await jobs.deleteRunning(request.runId);

  logger.info({ ...request, jobs: deleted }, 'Run has ended; no worker Job is left running');
}

async function isRunOpen(
  deps: StationFlowDeps,
  request: RunRequest,
  signal: AbortSignal,
): Promise<boolean> {
  const open: boolean = await deps.runCheck.isOpen(request, signal);

  if (!open) await deleteLeftJobs(deps, request);

  return open;
}

// NOTE: clears only right after the run check says open; on an older answer it could delete a newer run's Job.
async function claimTicket(
  deps: StationFlowDeps,
  run: RunRequest,
  signal: AbortSignal,
): Promise<boolean> {
  const open: boolean = await isRunOpen(deps, run, signal);

  if (open) await deps.olderJobs.clear(run, signal);

  return open;
}

// NOTE: after each budget wait the ticket and the run are checked again, since either may be gone by then.
async function validate(
  deps: StationFlowDeps,
  message: StationRequested,
  run: RunRequest,
  signal: AbortSignal,
): Promise<boolean> {
  const { ticketId, requestId }: RunRequest = run;
  const request: TicketRequest = { ticketId, requestId };
  const ticketWait: TicketWaitOptions = { signal };

  for (;;) {
    const found: Ticket | undefined = await deps.ticketCheck.waitForTicket(request, ticketWait);

    // NOTE: TicketCheck logged the missing ticket or invalid id; its run can have no worker.
    if (!found) {
      await deleteLeftJobs(deps, run);

      return false;
    }

    // NOTE: before the budget and capacity waits, since a Job left running may hold the slot they wait for.
    const open: boolean = await claimTicket(deps, run, signal);

    if (!open) return false;

    const allowed: boolean = await hasBudget(deps, message, request, signal);

    if (allowed) return true;

    await sleepOnBudget(deps, signal);
  }
}

// NOTE: resolving commits the offset: only once the run's Job exists, or the ticket is gone or the run ended.
export function createStationFlow(deps: StationFlowDeps): StationFlow {
  const { capacity, jobCreator }: StationFlowDeps = deps;

  return async (message, { requestId, signal }) => {
    const run: RunRequest = { ticketId: message.ticket_id, runId: message.run_id, requestId };
    const capacityWait: WaitOptions = { signal };
    const valid: boolean = await validate(deps, message, run, signal);

    if (!valid) return;

    await capacity.waitForCapacity(capacityWait);

    // NOTE: again, since the run may have ended or another of the ticket started during the waits.
    const open: boolean = await claimTicket(deps, run, signal);

    if (!open) return;

    // NOTE: an abort that lands as the older Jobs are cleared must not start a worker no one will commit.
    signal.throwIfAborted();

    const result: StationJobResult = await jobCreator.createForStation(message);
    const log: StationJobLog = jobLog(message, requestId, result);

    logger.info(log, 'Worker Job exists');

    // NOTE: a stop handled before the create found no Job, so only this check can remove the new one.
    await isRunOpen(deps, run, signal);
  };
}
