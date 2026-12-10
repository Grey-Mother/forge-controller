import { CapacityGate } from '../../src/runner/capacity';
import { register } from 'prom-client';
import { vi } from 'vitest';

// logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
vi.mock('../../src/helpers/logger', () => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

const config = { maxWorkers: 2, retryIntervalMs: 15_000 };

async function metricValue(name: string, labels: Record<string, string> = {}): Promise<number> {
  const metric = await register.getSingleMetric(name)?.get();
  const sample = metric?.values.find((value) =>
    Object.entries(labels).every(([key, label]) => value.labels[key] === label),
  );

  return sample?.value ?? NaN;
}

async function admissionWaits(outcome: string): Promise<number> {
  const metric = await register.getSingleMetric('forge_runner_admission_wait_seconds')?.get();
  const sample = metric?.values.find(
    (value) =>
      (value as { metricName?: string }).metricName ===
        'forge_runner_admission_wait_seconds_count' && value.labels.outcome === outcome,
  );

  return sample?.value ?? 0;
}

describe('CapacityGate', function () {
  describe('check', function () {
    it('should admit while fewer than max_workers Jobs run', async function () {
      const gate = new CapacityGate({ countRunning: async () => 1 }, config);

      await expect(gate.check()).resolves.toEqual({ admitted: true, running: 1, maxWorkers: 2 });
      expect(await metricValue('forge_runner_workers_running')).toBe(1);
    });

    it('should block at max_workers, labelled global', async function () {
      const gate = new CapacityGate({ countRunning: async () => 2 }, config);

      await expect(gate.check()).resolves.toEqual({
        admitted: false,
        running: 2,
        maxWorkers: 2,
        blockedBy: 'global',
      });
    });
  });

  describe('waitForCapacity', function () {
    it('should sleep retry_interval and check again until there is room', async function () {
      const countRunning = vi
        .fn()
        .mockResolvedValueOnce(2)
        .mockResolvedValueOnce(3)
        .mockResolvedValue(1);
      const sleep = vi.fn(async () => {
        // While sleeping, the request is reported as waiting on the global limit.
        expect(await metricValue('forge_runner_waiting', { blocked_by: 'global' })).toBe(1);
      });
      const gate = new CapacityGate({ countRunning }, config, sleep);

      await expect(gate.waitForCapacity()).resolves.toMatchObject({
        admitted: true,
        running: 1,
      });
      expect(countRunning).toHaveBeenCalledTimes(3);
      expect(sleep).toHaveBeenCalledTimes(2);
      expect(sleep).toHaveBeenCalledWith(15_000, undefined);
      expect(await metricValue('forge_runner_waiting', { blocked_by: 'global' })).toBe(0);
    });

    it('should wait and retry when the count fails, not admit', async function () {
      const countRunning = vi
        .fn()
        .mockRejectedValueOnce(new Error('API down'))
        .mockResolvedValue(0);
      const sleep = vi.fn(async () => {});
      const gate = new CapacityGate({ countRunning }, config, sleep);

      await expect(gate.waitForCapacity()).resolves.toMatchObject({ admitted: true });
      expect(sleep).toHaveBeenCalledTimes(1);
    });

    it('should report a failed count as waiting on k8s, not on the global limit', async function () {
      const countRunning = vi
        .fn()
        .mockRejectedValueOnce(new Error('API down'))
        .mockResolvedValueOnce(2) // then full
        .mockResolvedValue(0);
      const seen: Array<[number, number]> = [];
      const sleep = vi.fn(async () => {
        seen.push([
          await metricValue('forge_runner_waiting', { blocked_by: 'k8s' }),
          await metricValue('forge_runner_waiting', { blocked_by: 'global' }),
        ]);
      });
      const gate = new CapacityGate({ countRunning }, config, sleep);

      await expect(gate.waitForCapacity()).resolves.toMatchObject({ admitted: true });
      // [k8s, global] while asleep: first the API outage, then the full cluster.
      expect(seen).toEqual([
        [1, 0],
        [0, 1],
      ]);
      expect(await metricValue('forge_runner_waiting', { blocked_by: 'k8s' })).toBe(0);
      expect(await metricValue('forge_runner_waiting', { blocked_by: 'global' })).toBe(0);
    });

    it('should record each wait once, as admitted or aborted', async function () {
      const admittedBefore: number = await admissionWaits('admitted');
      const abortedBefore: number = await admissionWaits('aborted');
      const admitting = new CapacityGate({ countRunning: async () => 0 }, config);
      const controller = new AbortController();
      const aborting = new CapacityGate({ countRunning: async () => 5 }, config, async () => {
        controller.abort();
      });

      await admitting.waitForCapacity();
      await expect(aborting.waitForCapacity({ signal: controller.signal })).rejects.toThrow();

      expect(await admissionWaits('admitted')).toBe(admittedBefore + 1);
      expect(await admissionWaits('aborted')).toBe(abortedBefore + 1);
    });

    it('should stop waiting when aborted', async function () {
      const controller = new AbortController();
      const gate = new CapacityGate({ countRunning: async () => 5 }, config, async () => {
        controller.abort();
      });

      await expect(gate.waitForCapacity({ signal: controller.signal })).rejects.toThrow();
      expect(await metricValue('forge_runner_waiting', { blocked_by: 'global' })).toBe(0);
    });

    it('should count every request waiting at once on the waiting gauge', async function () {
      const gauge = () => metricValue('forge_runner_waiting', { blocked_by: 'global' });
      const wake: Array<() => void> = [];
      let asleep!: () => void;
      let nextAsleep = new Promise<void>((resolve) => (asleep = resolve));
      const sleep = vi.fn(
        () =>
          new Promise<void>((resolve) => {
            wake.push(resolve);
            asleep();
          }),
      );
      let running = 2; // full until a test step frees a slot
      const gate = new CapacityGate({ countRunning: async () => running }, config, sleep);

      const first = gate.waitForCapacity();
      await nextAsleep;
      nextAsleep = new Promise<void>((resolve) => (asleep = resolve));
      const second = gate.waitForCapacity();
      await nextAsleep;
      expect(await gauge()).toBe(2);

      running = 1;
      wake[0]();
      await expect(first).resolves.toMatchObject({ admitted: true });
      // The other request is still held: the gauge must not drop to 0.
      expect(await gauge()).toBe(1);

      wake[1]();
      await expect(second).resolves.toMatchObject({ admitted: true });
      expect(await gauge()).toBe(0);
    });

    it('should really sleep retry_interval with the default sleep', async function () {
      const countRunning = vi.fn().mockResolvedValueOnce(2).mockResolvedValue(0);
      const gate = new CapacityGate({ countRunning }, { maxWorkers: 2, retryIntervalMs: 50 });
      const started: number = Date.now();

      await expect(gate.waitForCapacity()).resolves.toMatchObject({ admitted: true });
      expect(Date.now() - started).toBeGreaterThanOrEqual(45);
      expect(countRunning).toHaveBeenCalledTimes(2);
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
        const countRunning = vi.fn().mockResolvedValueOnce(2).mockResolvedValue(0);
        const heartbeat = vi.fn();
        const gate = new CapacityGate({ countRunning }, config, fakeSleep);

        const wait = gate.waitForCapacity({ heartbeat, heartbeatIntervalMs: 1000 });

        await vi.advanceTimersByTimeAsync(15_000);
        await expect(wait).resolves.toMatchObject({ admitted: true });
        expect(heartbeat).toHaveBeenCalledTimes(15);

        await vi.advanceTimersByTimeAsync(5000);
        expect(heartbeat).toHaveBeenCalledTimes(15);
      });

      it('should keep heartbeating while the count fails', async function () {
        vi.useFakeTimers();
        const countRunning = vi
          .fn()
          .mockRejectedValueOnce(new Error('API down'))
          .mockResolvedValue(0);
        const heartbeat = vi.fn();
        const gate = new CapacityGate({ countRunning }, config, fakeSleep);

        const wait = gate.waitForCapacity({ heartbeat });

        await vi.advanceTimersByTimeAsync(15_000);
        await expect(wait).resolves.toMatchObject({ admitted: true });
        expect(heartbeat).toHaveBeenCalledTimes(15);
      });

      it('should keep going when a heartbeat rejects', async function () {
        vi.useFakeTimers();
        const countRunning = vi.fn().mockResolvedValueOnce(2).mockResolvedValue(0);
        const heartbeat = vi
          .fn()
          .mockRejectedValueOnce(new Error('rebalancing'))
          .mockResolvedValue(undefined);
        const gate = new CapacityGate({ countRunning }, config, fakeSleep);

        const wait = gate.waitForCapacity({ heartbeat });

        await vi.advanceTimersByTimeAsync(15_000);
        await expect(wait).resolves.toMatchObject({ admitted: true });
        expect(heartbeat).toHaveBeenCalledTimes(15);
      });

      it('should stop heartbeating when aborted', async function () {
        vi.useFakeTimers();
        const controller = new AbortController();
        const heartbeat = vi.fn();
        const gate = new CapacityGate({ countRunning: async () => 5 }, config, fakeSleep);

        const wait = gate.waitForCapacity({ signal: controller.signal, heartbeat });
        const rejected = expect(wait).rejects.toThrow();

        await vi.advanceTimersByTimeAsync(3000);
        controller.abort();
        await rejected;
        await vi.advanceTimersByTimeAsync(5000);
        expect(heartbeat).toHaveBeenCalledTimes(3);
      });
    });
  });
});
