import { ForgeApiClient, ForgeApiError } from '../integrations/forge-api/forge-api.client';
import { Budget } from '../integrations/forge-api/forge-api.types';
import { TicketRequest } from './ticket-check';
import { logger } from '../helpers/logger';

// NOTE: validation step 3; the flow owns the wait, so this never sleeps.
export class BudgetCheck {
  constructor(private readonly forgeApi: Pick<ForgeApiClient, 'getBudget'>) {}

  // NOTE: false when forge-api says no and when it gives no usable answer; only an abort rejects.
  async isAllowed(request: TicketRequest, signal: AbortSignal): Promise<boolean> {
    try {
      const { allowed }: Budget = await this.forgeApi.getBudget(request.requestId, signal);

      if (!allowed) logger.info(request, 'No budget left; waiting');

      return allowed;
    } catch (err) {
      signal.throwIfAborted();

      // NOTE: the client logged a ForgeApiError already; anything else is unexpected.
      if (!(err instanceof ForgeApiError))
        logger.error({ ...request, err }, 'Budget lookup failed unexpectedly');

      logger.info(request, 'forge-api gave no budget answer; waiting');

      return false;
    }
  }
}
