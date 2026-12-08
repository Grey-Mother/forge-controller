import { TicketCheck } from '../../src/runner/ticket-check';
import { register } from 'prom-client';
import { vi } from 'vitest';

// logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const { logger } = vi.hoisted(() => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

vi.mock('../../src/helpers/logger', () => ({ logger }));

const config = { retryIntervalMs: 15_000 };
const request = { ticket: 'FAC-123', requestId: 'station.requested-0-42' };

async function metricValue(name: string, labels: Record<string, string> = {}): Promise<number> {
  const metric = await register.getSingleMetric(name)?.get();
  const sample = metric?.values.find((value) =>
    Object.entries(labels).every(([key, label]) => value.labels[key] === label),
  );

  return sample?.value ?? NaN;
}

beforeEach(function () {
  vi.clearAllMocks();
});

describe('TicketCheck.waitForTicket', function () {
  it('should resolve found when the ticket exists, without sleeping', async function () {
    const getTicket = vi.fn().mockResolvedValue('found');
    const sleep = vi.fn();
    const check = new TicketCheck({ getTicket }, config, sleep);

    await expect(check.waitForTicket(request)).resolves.toBe('found');
    expect(getTicket).toHaveBeenCalledWith('FAC-123', 'station.requested-0-42', undefined);
    expect(sleep).not.toHaveBeenCalled();
  });

  it('should resolve not_found, log the ticket and count it', async function () {
    const before: number = (await metricValue('forge_runner_tickets_not_found_total')) || 0;
    const sleep = vi.fn();
    const check = new TicketCheck({ getTicket: async () => 'not_found' }, config, sleep);

    await expect(check.waitForTicket(request)).resolves.toBe('not_found');
    expect(await metricValue('forge_runner_tickets_not_found_total')).toBe(before + 1);
    expect(logger.warn).toHaveBeenCalledWith(
      { ticket: 'FAC-123', requestId: 'station.requested-0-42' },
      'Ticket not found in forge-api; dropping the request',
    );
    expect(sleep).not.toHaveBeenCalled();
  });

  it('should sleep retry_interval and check again while forge-api does not answer', async function () {
    const getTicket = vi
      .fn()
      .mockResolvedValueOnce('unavailable')
      .mockResolvedValueOnce('unavailable')
      .mockResolvedValue('found');
    const sleep = vi.fn(async () => {
      // While sleeping, the request is reported as waiting on forge-api.
      expect(await metricValue('forge_runner_waiting', { blocked_by: 'forge_api' })).toBe(1);
    });
    const onWait = vi.fn();
    const check = new TicketCheck({ getTicket }, config, sleep);

    await expect(check.waitForTicket(request, { onWait })).resolves.toBe('found');
    expect(getTicket).toHaveBeenCalledTimes(3);
    expect(sleep).toHaveBeenCalledTimes(2);
    expect(sleep).toHaveBeenCalledWith(15_000, undefined);
    expect(onWait).toHaveBeenCalledTimes(2);
    expect(await metricValue('forge_runner_waiting', { blocked_by: 'forge_api' })).toBe(0);
  });

  it('should resolve not_found after retries if the ticket turns out missing', async function () {
    const getTicket = vi.fn().mockResolvedValueOnce('unavailable').mockResolvedValue('not_found');
    const check = new TicketCheck({ getTicket }, config, async () => {});

    await expect(check.waitForTicket(request)).resolves.toBe('not_found');
    expect(getTicket).toHaveBeenCalledTimes(2);
    expect(await metricValue('forge_runner_waiting', { blocked_by: 'forge_api' })).toBe(0);
  });

  it('should stop waiting when aborted, and clear the waiting gauge', async function () {
    const controller = new AbortController();
    const check = new TicketCheck({ getTicket: async () => 'unavailable' }, config, async () => {
      controller.abort();
    });

    await expect(
      check.waitForTicket(request, { signal: controller.signal }),
    ).rejects.toHaveProperty('name', 'AbortError');
    expect(await metricValue('forge_runner_waiting', { blocked_by: 'forge_api' })).toBe(0);
  });

  it('should not ask forge-api when already aborted', async function () {
    const getTicket = vi.fn();
    const check = new TicketCheck({ getTicket }, config);

    await expect(
      check.waitForTicket(request, { signal: AbortSignal.abort() }),
    ).rejects.toHaveProperty('name', 'AbortError');
    expect(getTicket).not.toHaveBeenCalled();
  });

  it('should propagate an onWait failure rather than keep waiting', async function () {
    const sleep = vi.fn();
    const check = new TicketCheck({ getTicket: async () => 'unavailable' }, config, sleep);

    await expect(
      check.waitForTicket(request, {
        onWait: async () => {
          throw new Error('heartbeat failed');
        },
      }),
    ).rejects.toThrow('heartbeat failed');
    expect(sleep).not.toHaveBeenCalled();
  });
});
