import { createStationFlow } from '../../src/runner/station.flow';
import { vi } from 'vitest';

// logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const { logger } = vi.hoisted(() => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

vi.mock('../../src/helpers/logger', () => ({ logger }));

const message = { ticket: 'FAC-123', station: 'build', attempt: 1 };
const requestId = 'forge.station.requested-0-42';

beforeEach(function () {
  vi.clearAllMocks();
});

describe('createStationFlow', function () {
  it.each(['not_found', 'invalid'] as const)(
    'should resolve (commit, no Job) when the ticket check answers %s',
    async function (lookup) {
      const waitForTicket = vi.fn().mockResolvedValue(lookup);
      const signal = new AbortController().signal;

      await expect(
        createStationFlow({ waitForTicket })(message, { requestId, signal }),
      ).resolves.toBeUndefined();
      expect(waitForTicket).toHaveBeenCalledWith({ ticket: 'FAC-123', requestId }, { signal });
    },
  );

  it('should hold a found message until the signal fires, then reject', async function () {
    const controller = new AbortController();
    const flow = createStationFlow({ waitForTicket: vi.fn().mockResolvedValue('found') });
    let settled = false;

    const running = flow(message, { requestId, signal: controller.signal }).finally(() => {
      settled = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(settled).toBe(false);
    expect(logger.warn).toHaveBeenCalledWith(
      expect.objectContaining({ ticket: 'FAC-123', requestId }),
      expect.stringContaining('holding the message uncommitted'),
    );

    const reason = new Error('shutdown');
    controller.abort(reason);
    await expect(running).rejects.toBe(reason);
  });

  it('should reject at once when the signal fired before the ticket was found', async function () {
    const controller = new AbortController();
    const reason = new Error('rebalance');
    const waitForTicket = vi.fn(async () => {
      controller.abort(reason);

      return 'found' as const;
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
