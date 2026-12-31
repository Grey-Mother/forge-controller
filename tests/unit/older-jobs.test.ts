import { OlderJobs, OlderJobsTimeoutError } from '../../src/runner/older-jobs';
import { LabelKeys, labelKeys } from '../../src/integrations/k8s/k8s.labels';
import { OlderJobsOutcome, RunRequest } from '../../src/runner/runner.types';
import { olderJobsDeleted, olderJobWaits } from '../utils/metrics';
import { V1Job } from '@kubernetes/client-node';
import { Sleep } from '../../src/runner/sleep';
import { randomUUID } from 'crypto';
import { Mock, vi } from 'vitest';

// NOTE: logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const { logger } = vi.hoisted(() => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

vi.mock('../../src/helpers/logger', () => ({ logger }));

describe('OlderJobs', function () {
  type Metrics = Record<OlderJobsOutcome | 'deleted', number>;

  const Labels: LabelKeys = labelKeys('forge');
  const POLL_INTERVAL_MS: number = 2000;
  const MAX_WAIT_MS: number = 5000;
  const REQUEST_ID: string = 'forge.station.requested-0-42';
  const DELETED_LOG: string = 'Deleted an older worker Job of the ticket';
  const NOTHING: Metrics = { deleted: 0, gone: 0, timeout: 0, aborted: 0, failed: 0 };

  let run: RunRequest;
  let oldRunId: string;
  let controller: AbortController;
  let listByTicket: Mock<(ticketId: string) => Promise<V1Job[]>>;
  let remove: Mock<(name: string) => Promise<boolean>>;
  let sleep: Mock<Sleep>;
  let before: Metrics;
  let olderJobs: OlderJobs;

  function workerJob(name: string, runId: string = oldRunId): V1Job {
    const labels: Record<string, string> = { [Labels.RUN_ID]: runId };
    const job: V1Job = { metadata: { name, uid: randomUUID(), labels } };

    return job;
  }

  function terminating(job: V1Job): V1Job {
    const deleted: V1Job = { ...job, metadata: { ...job.metadata, deletionTimestamp: new Date() } };

    return deleted;
  }

  function finished(job: V1Job): V1Job {
    const complete: V1Job = {
      ...job,
      status: { conditions: [{ type: 'Complete', status: 'True' }] },
    };

    return complete;
  }

  function terminatingJob(name: string, runId?: string): V1Job {
    const running: V1Job = workerJob(name, runId);
    const job: V1Job = terminating(running);

    return job;
  }

  function finishedJob(name: string): V1Job {
    const running: V1Job = workerJob(name);
    const job: V1Job = finished(running);

    return job;
  }

  function finishedTerminatingJob(name: string): V1Job {
    const complete: V1Job = finishedJob(name);
    const job: V1Job = terminating(complete);

    return job;
  }

  async function readMetrics(): Promise<Metrics> {
    const metrics: Metrics = {
      deleted: await olderJobsDeleted(),
      gone: await olderJobWaits('gone'),
      timeout: await olderJobWaits('timeout'),
      aborted: await olderJobWaits('aborted'),
      failed: await olderJobWaits('failed'),
    };

    return metrics;
  }

  async function expectCounted(expected: Partial<Metrics>): Promise<void> {
    const after: Metrics = await readMetrics();
    const added: Metrics = {
      deleted: after.deleted - before.deleted,
      gone: after.gone - before.gone,
      timeout: after.timeout - before.timeout,
      aborted: after.aborted - before.aborted,
      failed: after.failed - before.failed,
    };

    expect(added).toEqual({ ...NOTHING, ...expected });
  }

  beforeEach(async function () {
    vi.clearAllMocks();
    vi.useFakeTimers();
    oldRunId = randomUUID();
    run = { ticketId: randomUUID(), runId: randomUUID(), requestId: REQUEST_ID };
    controller = new AbortController();
    listByTicket = vi.fn().mockResolvedValue([]);
    remove = vi.fn().mockResolvedValue(true);
    sleep = vi.fn(async (ms: number): Promise<void> => {
      vi.advanceTimersByTime(ms);
    });

    olderJobs = new OlderJobs(
      { listByTicket, delete: remove, labels: Labels },
      { maxWaitMs: MAX_WAIT_MS },
      sleep,
    );

    before = await readMetrics();
  });

  afterEach(function () {
    vi.useRealTimers();
  });

  it.each([
    { label: 'the ticket has no Job', found: (): V1Job[] => [] },
    { label: "only this run's Job runs", found: (): V1Job[] => [workerJob('own', run.runId)] },
    {
      label: "only this run's Job is terminating",
      found: (): V1Job[] => [terminatingJob('own', run.runId)],
    },
    { label: "another run's Job has finished", found: (): V1Job[] => [finishedJob('old')] },
  ])('should do nothing when $label', async function ({ found }) {
    const jobs: V1Job[] = found();

    listByTicket.mockResolvedValue(jobs);

    await expect(olderJobs.clear(run, controller.signal)).resolves.toBeUndefined();
    expect(listByTicket).toHaveBeenCalledExactlyOnceWith(run.ticketId);
    expect(remove).not.toHaveBeenCalled();
    expect(sleep).not.toHaveBeenCalled();
    expect(logger.info).not.toHaveBeenCalled();
    await expectCounted({});
  });

  it("should keep this run's Job when the request has the run id in upper case", async function () {
    const upper: RunRequest = { ...run, runId: run.runId.toUpperCase() };

    listByTicket.mockResolvedValue([workerJob('own', run.runId)]);

    await expect(olderJobs.clear(upper, controller.signal)).resolves.toBeUndefined();
    expect(remove).not.toHaveBeenCalled();
    await expectCounted({});
  });

  it('should delete a running Job of another run, and resolve only once it is gone', async function () {
    const old: V1Job = workerJob('old');

    listByTicket
      .mockResolvedValueOnce([old, workerJob('own', run.runId)])
      .mockResolvedValueOnce([terminating(old), workerJob('own', run.runId)])
      .mockResolvedValueOnce([terminating(old), workerJob('own', run.runId)])
      .mockResolvedValue([workerJob('own', run.runId)]);

    await expect(olderJobs.clear(run, controller.signal)).resolves.toBeUndefined();
    expect(remove).toHaveBeenCalledExactlyOnceWith('old');
    expect(listByTicket).toHaveBeenCalledTimes(4);
    expect(sleep.mock.calls).toEqual([
      [POLL_INTERVAL_MS, controller.signal],
      [POLL_INTERVAL_MS, controller.signal],
    ]);

    expect(logger.info.mock.calls).toEqual([
      [
        {
          job: 'old',
          ticketId: run.ticketId,
          oldRunId,
          newRunId: run.runId,
          requestId: REQUEST_ID,
        },
        DELETED_LOG,
      ],
    ]);

    await expectCounted({ deleted: 1, gone: 1 });
  });

  it.each([
    { label: 'already terminating', found: (): V1Job => terminatingJob('old') },
    { label: 'finished and terminating', found: (): V1Job => finishedTerminatingJob('old') },
  ])('should wait for a Job that is $label, and not delete it', async function ({ found }) {
    const old: V1Job = found();

    listByTicket.mockResolvedValueOnce([old]).mockResolvedValueOnce([old]).mockResolvedValue([]);

    await expect(olderJobs.clear(run, controller.signal)).resolves.toBeUndefined();
    expect(remove).not.toHaveBeenCalled();
    expect(sleep).toHaveBeenCalledTimes(1);
    expect(logger.info).not.toHaveBeenCalled();
    await expectCounted({ gone: 1 });
  });

  it('should delete every older Job, and wait for all of them', async function () {
    const first: V1Job = workerJob('first');
    const second: V1Job = workerJob('second', randomUUID());

    listByTicket
      .mockResolvedValueOnce([first, second])
      .mockResolvedValueOnce([terminating(first), terminating(second)])
      .mockResolvedValueOnce([terminating(second)])
      .mockResolvedValue([]);

    await expect(olderJobs.clear(run, controller.signal)).resolves.toBeUndefined();
    expect(remove.mock.calls).toEqual([['first'], ['second']]);
    expect(sleep).toHaveBeenCalledTimes(2);
    await expectCounted({ deleted: 2, gone: 1 });
  });

  it('should count and log a Job that is already gone (404) as deleted', async function () {
    listByTicket.mockResolvedValueOnce([workerJob('old')]);
    remove.mockResolvedValue(false);

    await expect(olderJobs.clear(run, controller.signal)).resolves.toBeUndefined();
    expect(sleep).not.toHaveBeenCalled();
    expect(logger.info).toHaveBeenCalledExactlyOnceWith(expect.any(Object), DELETED_LOG);
    await expectCounted({ deleted: 1, gone: 1 });
  });

  it('should neither delete nor wait for a Job that appears during the wait', async function () {
    const old: V1Job = workerJob('old');
    // NOTE: the same name with another uid is another Job, too.
    const recreated: V1Job = { metadata: { ...old.metadata, uid: randomUUID() } };
    const newer: V1Job = workerJob('newer', randomUUID());

    listByTicket
      .mockResolvedValueOnce([old])
      .mockResolvedValueOnce([terminating(old), newer])
      .mockResolvedValue([recreated, newer]);

    await expect(olderJobs.clear(run, controller.signal)).resolves.toBeUndefined();
    expect(remove).toHaveBeenCalledExactlyOnceWith('old');
    expect(sleep).toHaveBeenCalledTimes(1);
    await expectCounted({ deleted: 1, gone: 1 });
  });

  it('should reject past the limit, with the last sleep cut to the time left', async function () {
    listByTicket.mockResolvedValue([terminatingJob('first'), terminatingJob('second')]);

    const result: Promise<void> = olderJobs.clear(run, controller.signal);

    await expect(result).rejects.toThrow(
      'Older worker Jobs of the ticket are not gone after 5000ms: first, second',
    );

    await expect(result).rejects.toBeInstanceOf(OlderJobsTimeoutError);
    const slept: number[] = sleep.mock.calls.map(([ms]: Parameters<Sleep>): number => ms);

    expect(slept).toEqual([POLL_INTERVAL_MS, POLL_INTERVAL_MS, 1000]);
    await expectCounted({ timeout: 1 });
  });

  describe('when the signal fires', function () {
    let reason: Error;

    beforeEach(function () {
      reason = new Error('rebalance');
    });

    it('should not even list when it fired before', async function () {
      controller.abort(reason);

      await expect(olderJobs.clear(run, controller.signal)).rejects.toBe(reason);
      expect(listByTicket).not.toHaveBeenCalled();
      await expectCounted({});
    });

    it('should delete nothing when it fires as the first list answers', async function () {
      listByTicket.mockImplementation(async (): Promise<V1Job[]> => {
        controller.abort(reason);

        return [workerJob('old')];
      });

      await expect(olderJobs.clear(run, controller.signal)).rejects.toBe(reason);
      expect(remove).not.toHaveBeenCalled();
      await expectCounted({ aborted: 1 });
    });

    it('should delete no further Job when it fires during a delete', async function () {
      listByTicket.mockResolvedValue([workerJob('first'), workerJob('second')]);
      remove.mockImplementation(async (): Promise<boolean> => {
        controller.abort(reason);

        return true;
      });

      await expect(olderJobs.clear(run, controller.signal)).rejects.toBe(reason);
      expect(remove).toHaveBeenCalledExactlyOnceWith('first');
      await expectCounted({ deleted: 1, aborted: 1 });
    });

    it('should stop the production sleep', async function () {
      const real: OlderJobs = new OlderJobs(
        { listByTicket, delete: remove, labels: Labels },
        { maxWaitMs: MAX_WAIT_MS },
      );

      listByTicket.mockResolvedValue([terminatingJob('old')]);

      const result: Promise<void> = real.clear(run, controller.signal);

      await vi.advanceTimersByTimeAsync(0);
      expect(listByTicket).toHaveBeenCalledTimes(2);
      controller.abort(reason);

      await expect(result).rejects.toMatchObject({ name: 'AbortError', cause: reason });
      await expectCounted({ aborted: 1 });
    });

    it('should reject when it fires as a poll finds the Job gone', async function () {
      listByTicket
        .mockResolvedValueOnce([terminatingJob('old')])
        .mockImplementation(async (): Promise<V1Job[]> => {
          controller.abort(reason);

          return [];
        });

      await expect(olderJobs.clear(run, controller.signal)).rejects.toBe(reason);
      await expectCounted({ aborted: 1 });
    });
  });

  describe('when Kubernetes fails', function () {
    let failure: Error;

    beforeEach(function () {
      failure = new Error('Kubernetes API unavailable');
    });

    it('should reject with the error of the first list', async function () {
      listByTicket.mockRejectedValue(failure);

      await expect(olderJobs.clear(run, controller.signal)).rejects.toBe(failure);
      expect(remove).not.toHaveBeenCalled();
      await expectCounted({});
    });

    it('should reject with the error of the second of two deletes', async function () {
      listByTicket.mockResolvedValue([workerJob('first'), workerJob('second')]);
      remove.mockResolvedValueOnce(true).mockRejectedValueOnce(failure);

      await expect(olderJobs.clear(run, controller.signal)).rejects.toBe(failure);
      expect(listByTicket).toHaveBeenCalledTimes(1);
      expect(logger.info).toHaveBeenCalledTimes(1);
      await expectCounted({ deleted: 1, failed: 1 });
    });

    it('should reject with the error of a poll', async function () {
      listByTicket.mockResolvedValueOnce([workerJob('old')]).mockRejectedValue(failure);

      await expect(olderJobs.clear(run, controller.signal)).rejects.toBe(failure);
      expect(sleep).not.toHaveBeenCalled();
      await expectCounted({ deleted: 1, failed: 1 });
    });
  });
});
