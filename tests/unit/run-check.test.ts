import { ForgeApiError } from '../../src/integrations/forge-api/forge-api.client';
import { Run } from '../../src/integrations/forge-api/forge-api.types';
import { RunRequest } from '../../src/runner/runner.types';
import { RunCheck } from '../../src/runner/run-check';
import { Sleep } from '../../src/runner/sleep';
import { waiting } from '../utils/metrics';
import { randomUUID } from 'crypto';
import { Mock, vi } from 'vitest';

// NOTE: logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const { logger } = vi.hoisted(() => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

vi.mock('../../src/helpers/logger', () => ({ logger }));

describe('RunCheck.isOpen', function () {
  const RETRY_INTERVAL_MS: number = 15_000;
  const ENDED_LOG: string = 'Run is not open in forge-api';
  const RETRY_LOG: string = 'forge-api unavailable; retrying the run check in 15000ms';
  const NO_ANSWER: ForgeApiError = new ForgeApiError('forge-api did not answer the ticket lookup');

  type GetRun = (
    ticketId: string,
    runId: string,
    requestId: string,
    signal?: AbortSignal,
  ) => Promise<Run | undefined>;

  let request: RunRequest;
  let controller: AbortController;
  let getRun: Mock<GetRun>;
  let sleep: Mock<Sleep>;
  let check: RunCheck;

  beforeEach(function () {
    vi.clearAllMocks();
    request = {
      ticketId: randomUUID(),
      runId: randomUUID(),
      requestId: 'forge.station.requested-0-42',
    };

    controller = new AbortController();
    getRun = vi.fn<GetRun>().mockResolvedValue({ id: request.runId, status: 'running' });
    sleep = vi.fn<Sleep>().mockResolvedValue(undefined);
    check = new RunCheck({ getRun }, { retryIntervalMs: RETRY_INTERVAL_MS }, sleep);
  });

  it.each([{ status: 'requested' }, { status: 'running' }])(
    'should be open when the run is $status',
    async function ({ status }) {
      getRun.mockResolvedValue({ id: request.runId, status });

      await expect(check.isOpen(request, controller.signal)).resolves.toBe(true);
      expect(getRun).toHaveBeenCalledExactlyOnceWith(
        request.ticketId,
        request.runId,
        request.requestId,
        controller.signal,
      );

      expect(sleep).not.toHaveBeenCalled();
      expect(logger.info).not.toHaveBeenCalled();
    },
  );

  it.each([
    { status: 'succeeded' },
    { status: 'incomplete' },
    { status: 'failed' },
    { status: 'a status forge added later' },
  ])('should not be open when the run is $status', async function ({ status }) {
    getRun.mockResolvedValue({ id: request.runId, status });

    await expect(check.isOpen(request, controller.signal)).resolves.toBe(false);
    expect(sleep).not.toHaveBeenCalled();
    expect(logger.info).toHaveBeenCalledExactlyOnceWith({ ...request, status }, ENDED_LOG);
  });

  it('should not be open when the run or its ticket is missing', async function () {
    getRun.mockResolvedValue(undefined);

    await expect(check.isOpen(request, controller.signal)).resolves.toBe(false);
    expect(sleep).not.toHaveBeenCalled();
    expect(logger.info).toHaveBeenCalledExactlyOnceWith(
      { ...request, status: undefined },
      ENDED_LOG,
    );
  });

  it('should ask again after each error, and count as one waiting request meanwhile', async function () {
    const before: number = await waiting('forge_api');
    const during: number[] = [];

    getRun.mockRejectedValueOnce(NO_ANSWER).mockRejectedValueOnce(NO_ANSWER);
    sleep.mockImplementation(async (): Promise<void> => {
      const sleeping: number = await waiting('forge_api');

      during.push(sleeping);
    });

    await expect(check.isOpen(request, controller.signal)).resolves.toBe(true);

    const after: number = await waiting('forge_api');

    expect(getRun).toHaveBeenCalledTimes(3);
    expect(sleep.mock.calls).toEqual([
      [RETRY_INTERVAL_MS, controller.signal],
      [RETRY_INTERVAL_MS, controller.signal],
    ]);

    expect(during).toEqual([before + 1, before + 1]);
    expect(after).toBe(before);
    expect(logger.info.mock.calls).toEqual([
      [request, RETRY_LOG],
      [request, RETRY_LOG],
    ]);

    expect(logger.error).not.toHaveBeenCalled();
  });

  it('should log an unexpected error and ask again', async function () {
    const err: TypeError = new TypeError('unexpected');

    getRun.mockRejectedValueOnce(err);

    await expect(check.isOpen(request, controller.signal)).resolves.toBe(true);
    expect(logger.error).toHaveBeenCalledExactlyOnceWith(
      { ...request, err },
      'Run lookup failed unexpectedly',
    );
  });

  it('should reject with the abort reason when the signal fires during the request', async function () {
    const reason: Error = new Error('rebalance');

    getRun.mockImplementation(async (): Promise<Run> => {
      controller.abort(reason);

      throw reason;
    });

    await expect(check.isOpen(request, controller.signal)).rejects.toBe(reason);
    expect(sleep).not.toHaveBeenCalled();
  });

  it('should ask nothing when the signal has already fired', async function () {
    const reason: Error = new Error('shutdown');

    controller.abort(reason);

    await expect(check.isOpen(request, controller.signal)).rejects.toBe(reason);
    expect(getRun).not.toHaveBeenCalled();
  });

  it('should stop waiting when the signal fires during the sleep', async function () {
    const reason: Error = new Error('rebalance');
    const before: number = await waiting('forge_api');
    // NOTE: the production sleep, which wraps the abort reason in an AbortError.
    const real: RunCheck = new RunCheck({ getRun }, { retryIntervalMs: RETRY_INTERVAL_MS });

    getRun.mockRejectedValue(NO_ANSWER);

    const asking: Promise<boolean> = real.isOpen(request, controller.signal);
    const stopped: Promise<void> = expect(asking).rejects.toMatchObject({
      name: 'AbortError',
      cause: reason,
    });

    await vi.waitFor(() => expect(logger.info).toHaveBeenCalledWith(request, RETRY_LOG));
    controller.abort(reason);
    await stopped;

    const after: number = await waiting('forge_api');

    expect(getRun).toHaveBeenCalledTimes(1);
    expect(after).toBe(before);
  });
});
