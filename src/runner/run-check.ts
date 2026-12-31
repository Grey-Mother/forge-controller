import { ForgeApiClient, ForgeApiError } from '../integrations/forge-api/forge-api.client';
import { Run } from '../integrations/forge-api/forge-api.types';
import { WaitingLabels, waitingGauge } from './runner.metrics';
import { TicketCheckConfig } from './ticket-check';
import { ForgeApi } from '../helpers/constants';
import { defaultSleep, Sleep } from './sleep';
import { RunRequest } from './runner.types';
import { logger } from '../helpers/logger';

function isOpenRun(run: Run | undefined): boolean {
  const statuses: readonly string[] = ForgeApi.OPEN_RUN_STATUSES;
  const open: boolean = run !== undefined && statuses.includes(run.status);

  return open;
}

// NOTE: asks forge-api whether a run may still have a worker; a missing run or ticket may not.
export class RunCheck {
  constructor(
    private readonly forgeApi: Pick<ForgeApiClient, 'getRun'>,
    private readonly config: TicketCheckConfig,
    private readonly sleepFn: Sleep = defaultSleep,
  ) {}

  // NOTE: asks until forge-api answers; an abort rejects.
  async isOpen(request: RunRequest, signal: AbortSignal): Promise<boolean> {
    const labels: WaitingLabels = { blocked_by: 'forge_api' };
    let waiting: boolean = false;

    try {
      for (;;) {
        signal.throwIfAborted();

        const open: boolean | undefined = await this.ask(request, signal);

        if (open !== undefined) return open;

        if (!waiting) waitingGauge.inc(labels);
        waiting = true;

        await this.sleepFn(this.config.retryIntervalMs, signal);
      }
    } finally {
      if (waiting) waitingGauge.dec(labels);
    }
  }

  // NOTE: undefined when forge-api gave no usable answer.
  private async ask(request: RunRequest, signal: AbortSignal): Promise<boolean | undefined> {
    const { ticketId, runId, requestId }: RunRequest = request;

    try {
      const run: Run | undefined = await this.forgeApi.getRun(ticketId, runId, requestId, signal);
      const open: boolean = isOpenRun(run);

      if (!open) logger.info({ ...request, status: run?.status }, 'Run is not open in forge-api');

      return open;
    } catch (err) {
      signal.throwIfAborted();

      // NOTE: the client logged a ForgeApiError; anything else is unexpected.
      if (!(err instanceof ForgeApiError))
        logger.error({ ...request, err }, 'Run lookup failed unexpectedly');

      logger.info(
        request,
        `forge-api unavailable; retrying the run check in ${this.config.retryIntervalMs}ms`,
      );

      return undefined;
    }
  }
}
