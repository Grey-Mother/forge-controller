import { ForgeApiError } from '../../src/integrations/forge-api/forge-api.client';
import { BudgetCheck, budgetCheckFor } from '../../src/runner/budget-check';
import { Budget } from '../../src/integrations/forge-api/forge-api.types';
import { TicketRequest } from '../../src/runner/ticket-check';
import { randomUUID } from 'crypto';
import { Mock, vi } from 'vitest';

// NOTE: logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const { logger } = vi.hoisted(() => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

vi.mock('../../src/helpers/logger', () => ({ logger }));

describe('BudgetCheck.isAllowed', function () {
  const NOT_ALLOWED_LOG: string = 'No budget left; waiting';
  const NO_ANSWER_LOG: string = 'forge-api gave no budget answer; waiting';
  const UNEXPECTED_LOG: string = 'Budget lookup failed unexpectedly; waiting';

  let request: TicketRequest;
  let controller: AbortController;
  let getBudget: Mock<(requestId: string, signal?: AbortSignal) => Promise<Budget>>;
  let check: BudgetCheck;

  beforeEach(function () {
    vi.clearAllMocks();
    request = { ticketId: randomUUID(), requestId: `forge.station.requested-0-${randomUUID()}` };
    controller = new AbortController();
    getBudget = vi.fn();
    check = new BudgetCheck({ getBudget });
  });

  it('should resolve true when forge-api allows, without a log', async function () {
    getBudget.mockResolvedValue({ allowed: true });

    const result: Promise<boolean> = check.isAllowed(request, controller.signal);

    await expect(result).resolves.toBe(true);
    expect(getBudget).toHaveBeenCalledExactlyOnceWith(request.requestId, controller.signal);
    expect(logger.info).not.toHaveBeenCalled();
  });

  it('should resolve false when forge-api does not allow, and log it', async function () {
    getBudget.mockResolvedValue({ allowed: false });

    const result: Promise<boolean> = check.isAllowed(request, controller.signal);

    await expect(result).resolves.toBe(false);
    expect(logger.info).toHaveBeenCalledExactlyOnceWith(request, NOT_ALLOWED_LOG);
  });

  it('should resolve false on a ForgeApiError, logged once by the client and here as no answer', async function () {
    const error: ForgeApiError = new ForgeApiError('forge-api budget lookup failed', {
      status: 503,
    });

    getBudget.mockRejectedValue(error);

    const result: Promise<boolean> = check.isAllowed(request, controller.signal);

    await expect(result).resolves.toBe(false);
    expect(logger.error).not.toHaveBeenCalled();
    expect(logger.info).toHaveBeenCalledExactlyOnceWith(request, NO_ANSWER_LOG);
  });

  it('should resolve false on an unexpected error, and log it once', async function () {
    const error: TypeError = new TypeError('boom');

    getBudget.mockRejectedValue(error);

    const result: Promise<boolean> = check.isAllowed(request, controller.signal);

    await expect(result).resolves.toBe(false);
    expect(logger.error).toHaveBeenCalledExactlyOnceWith(
      { ...request, err: error },
      UNEXPECTED_LOG,
    );

    expect(logger.info).not.toHaveBeenCalled();
  });

  it('should reject with the abort reason when aborted during the lookup', async function () {
    const reason: Error = new Error('rebalance');

    getBudget.mockImplementation(async (): Promise<Budget> => {
      controller.abort(reason);

      throw reason;
    });

    const result: Promise<boolean> = check.isAllowed(request, controller.signal);

    await expect(result).rejects.toBe(reason);
    expect(logger.info).not.toHaveBeenCalled();
    expect(logger.error).not.toHaveBeenCalled();
  });
});

describe('budgetCheckFor', function () {
  let getBudget: Mock<(requestId: string, signal?: AbortSignal) => Promise<Budget>>;

  beforeEach(function () {
    getBudget = vi.fn();
  });

  it('should give no BudgetCheck when the flag is off', function () {
    const check: BudgetCheck | undefined = budgetCheckFor(false, { getBudget });

    expect(check).toBeUndefined();
  });

  it('should give a BudgetCheck over the client when the flag is on', function () {
    const check: BudgetCheck | undefined = budgetCheckFor(true, { getBudget });

    expect(check).toBeInstanceOf(BudgetCheck);
  });
});
