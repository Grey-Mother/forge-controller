import { createStationFlow } from '../../src/runner/station.flow';
import { register } from 'prom-client';
import { vi } from 'vitest';

// logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const { logger } = vi.hoisted(() => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

vi.mock('../../src/helpers/logger', () => ({ logger }));

const ticket = {
  id: '9b2e6c1d-0a3f-4c8b-8e7d-5f4a2b1c9d07',
  key: 'GM-42',
  title: 't',
  status: 'ready',
  repositories: [],
};
const message = {
  run_id: '3f1c2a9e-7b4d-4e0a-9c61-2d8f5b7a1e44',
  ticket_id: '9b2e6c1d-0a3f-4c8b-8e7d-5f4a2b1c9d07',
  ticket_key: 'GM-42',
  station: 'build',
  agent_type: 'code',
  attempt: 1,
  repositories: ['grey-mother/forge', 'grey-mother/agent'],
};
const requestId = 'forge.station.requested-0-42';

async function holding(): Promise<number> {
  const metric = await register.getSingleMetric('forge_runner_waiting')?.get();

  return metric?.values.find((value) => value.labels.blocked_by === 'job_creation')?.value ?? 0;
}

beforeEach(function () {
  vi.clearAllMocks();
});

describe('createStationFlow', function () {
  it('should resolve (commit, no Job) when the ticket check drops the message', async function () {
    const waitForTicket = vi.fn().mockResolvedValue(undefined);
    const signal = new AbortController().signal;

    await expect(
      createStationFlow({ waitForTicket })(message, { requestId, signal }),
    ).resolves.toBeUndefined();
    expect(waitForTicket).toHaveBeenCalledWith(
      { ticketId: '9b2e6c1d-0a3f-4c8b-8e7d-5f4a2b1c9d07', requestId },
      { signal },
    );
  });

  it('should hold a found message until the signal fires, then reject', async function () {
    const controller = new AbortController();
    const flow = createStationFlow({ waitForTicket: vi.fn().mockResolvedValue(ticket) });
    let settled = false;

    const running = flow(message, { requestId, signal: controller.signal }).finally(() => {
      settled = true;
    });
    await vi.waitFor(() =>
      expect(logger.warn).toHaveBeenCalledWith(
        expect.objectContaining({
          ticketId: '9b2e6c1d-0a3f-4c8b-8e7d-5f4a2b1c9d07',
          ticket: 'GM-42',
          requestId,
        }),
        expect.stringContaining('holding the message uncommitted'),
      ),
    );
    expect(settled).toBe(false);
    expect(await holding()).toBe(1);

    const reason = new Error('shutdown');
    controller.abort(reason);
    await expect(running).rejects.toBe(reason);
    expect(await holding()).toBe(0);
  });

  it('should reject at once when the signal fired before the ticket was found', async function () {
    const controller = new AbortController();
    const reason = new Error('rebalance');
    const waitForTicket = vi.fn(async () => {
      controller.abort(reason);

      return ticket;
    });

    await expect(
      createStationFlow({ waitForTicket })(message, { requestId, signal: controller.signal }),
    ).rejects.toBe(reason);
  });

  it('should reject when the ticket check rejects', async function () {
    const err = new Error('aborted');
    const flow = createStationFlow({ waitForTicket: vi.fn().mockRejectedValue(err) });

    await expect(flow(message, { requestId, signal: new AbortController().signal })).rejects.toBe(
      err,
    );
  });
});
