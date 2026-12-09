import { TicketCheck } from '../../src/runner/ticket-check';
import { register } from 'prom-client';
import { vi } from 'vitest';

// logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const { logger } = vi.hoisted(() => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

vi.mock('../../src/helpers/logger', () => ({ logger }));

const config = { retryIntervalMs: 15_000 };
const TICKET_ID = '35c396a1-bff2-46c2-9354-3b5216996597';
const request = { ticketId: TICKET_ID, requestId: 'station.requested-0-42' };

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
    expect(getTicket).toHaveBeenCalledWith(TICKET_ID, 'station.requested-0-42', undefined);
    expect(sleep).not.toHaveBeenCalled();
  });

  it('should resolve not_found, log the ticket and count it', async function () {
    const before: number = (await metricValue('forge_runner_tickets_not_found_total')) || 0;
    const sleep = vi.fn();
    const check = new TicketCheck({ getTicket: async () => 'not_found' }, config, sleep);

    await expect(check.waitForTicket(request)).resolves.toBe('not_found');
    expect(await metricValue('forge_runner_tickets_not_found_total')).toBe(before + 1);
    expect(logger.warn).toHaveBeenCalledWith(
      { ticketId: TICKET_ID, requestId: 'station.requested-0-42' },
      'Ticket not found in forge-api; dropping the request',
    );
    expect(sleep).not.toHaveBeenCalled();
  });

  it('should resolve invalid, log it as a bad message and not count it as not found', async function () {
    const before: number = (await metricValue('forge_runner_tickets_not_found_total')) || 0;
    const sleep = vi.fn();
    const check = new TicketCheck({ getTicket: async () => 'invalid' }, config, sleep);

    await expect(check.waitForTicket({ ...request, ticketId: 'GM-123' })).resolves.toBe('invalid');
    expect((await metricValue('forge_runner_tickets_not_found_total')) || 0).toBe(before);
    expect(logger.error).toHaveBeenCalledWith(
      { ticketId: 'GM-123', requestId: 'station.requested-0-42' },
      'Invalid ticket id; dropping the request',
    );
    expect(logger.warn).not.toHaveBeenCalled();
    expect(sleep).not.toHaveBeenCalled();
  });

  it('should count every request waiting at once on the waiting gauge', async function () {
    const gauge = () => metricValue('forge_runner_waiting', { blocked_by: 'forge_api' });
    let answerFirst!: () => void;
    let answerSecond!: () => void;
    const firstAsleep = new Promise<void>((resolve) => {
      answerFirst = resolve;
    });
    const secondAsleep = new Promise<void>((resolve) => {
      answerSecond = resolve;
    });
    const wake: Array<() => void> = [];
    const sleep = vi.fn(
      () =>
        new Promise<void>((resolve) => {
          wake.push(resolve);
          (wake.length === 1 ? answerFirst : answerSecond)();
        }),
    );
    const getTicket = vi
      .fn()
      .mockResolvedValueOnce('unavailable')
      .mockResolvedValueOnce('unavailable')
      .mockResolvedValue('found');
    const check = new TicketCheck({ getTicket }, config, sleep);

    const first = check.waitForTicket({ ...request, requestId: 'r1' });
    await firstAsleep;
    const second = check.waitForTicket({ ...request, requestId: 'r2' });
    await secondAsleep;
    expect(await gauge()).toBe(2);

    wake[0]();
    await expect(first).resolves.toBe('found');
    // The other request is still held: the gauge must not drop to 0.
    expect(await gauge()).toBe(1);

    wake[1]();
    await expect(second).resolves.toBe('found');
    expect(await gauge()).toBe(0);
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
    const check = new TicketCheck({ getTicket }, config, sleep);

    await expect(check.waitForTicket(request)).resolves.toBe('found');
    expect(getTicket).toHaveBeenCalledTimes(3);
    expect(sleep).toHaveBeenCalledTimes(2);
    expect(sleep).toHaveBeenCalledWith(15_000, undefined);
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

  describe('heartbeat', function () {
    // vi's fake timers patch the global setTimeout, not timers/promises: sleep on the global one.
    const fakeSleep = (ms: number, signal?: AbortSignal): Promise<void> =>
      new Promise((resolve, reject) => {
        const timer = setTimeout(resolve, ms);

        signal?.addEventListener('abort', () => {
          clearTimeout(timer);
          reject(signal.reason);
        });
      });

    afterEach(function () {
      vi.useRealTimers();
    });

    it('should heartbeat on its own timer through a retry_interval longer than the session', async function () {
      vi.useFakeTimers();
      const getTicket = vi.fn().mockResolvedValueOnce('unavailable').mockResolvedValue('found');
      const heartbeat = vi.fn();
      const check = new TicketCheck({ getTicket }, config, fakeSleep);

      const wait = check.waitForTicket(request, { heartbeat, heartbeatIntervalMs: 1000 });

      await vi.advanceTimersByTimeAsync(15_000);
      await expect(wait).resolves.toBe('found');
      expect(heartbeat).toHaveBeenCalledTimes(15);

      await vi.advanceTimersByTimeAsync(5000);
      expect(heartbeat).toHaveBeenCalledTimes(15);
    });

    it('should heartbeat while a forge-api request is in flight', async function () {
      vi.useFakeTimers();
      const getTicket = vi.fn(
        () => new Promise<'found'>((resolve) => setTimeout(() => resolve('found'), 5000)),
      );
      const heartbeat = vi.fn();
      const check = new TicketCheck({ getTicket }, config, fakeSleep);

      const wait = check.waitForTicket(request, { heartbeat });

      await vi.advanceTimersByTimeAsync(5000);
      await expect(wait).resolves.toBe('found');
      expect(heartbeat).toHaveBeenCalledTimes(5);
    });

    it('should keep waiting when a heartbeat rejects, and log it', async function () {
      vi.useFakeTimers();
      const getTicket = vi.fn().mockResolvedValueOnce('unavailable').mockResolvedValue('found');
      const heartbeat = vi
        .fn()
        .mockRejectedValueOnce(new Error('rebalancing'))
        .mockResolvedValue(undefined);
      const check = new TicketCheck({ getTicket }, config, fakeSleep);

      const wait = check.waitForTicket(request, { heartbeat });

      await vi.advanceTimersByTimeAsync(15_000);
      await expect(wait).resolves.toBe('found');
      expect(heartbeat).toHaveBeenCalledTimes(15);
      expect(logger.warn).toHaveBeenCalledWith(
        { err: expect.any(Error) },
        'Heartbeat while waiting for forge-api failed',
      );
    });
  });
});
