import { olderJobsDeletedCounter, olderJobWaitHistogram } from './runner.metrics';
import { OlderJobsConfig, OlderJobsOutcome, RunRequest } from './runner.types';
import { JobsRepository } from '../integrations/k8s/k8s.jobs';
import { isJobRunning } from '../integrations/k8s/k8s.labels';
import { OlderJobWait } from '../helpers/constants';
import { V1Job } from '@kubernetes/client-node';
import { defaultSleep, Sleep } from './sleep';
import { logger } from '../helpers/logger';

export class OlderJobsTimeoutError extends Error {
  override readonly name: string = 'OlderJobsTimeoutError';

  constructor(jobs: V1Job[], maxWaitMs: number) {
    const names: string = jobs.map(nameOf).join(', ');

    super(`Older worker Jobs of the ticket are not gone after ${maxWaitMs}ms: ${names}`);
  }
}

function nameOf(job: V1Job): string {
  const name: string = job.metadata!.name!;

  return name;
}

function uidOf(job: V1Job): string | undefined {
  const uid: string | undefined = job.metadata?.uid;

  return uid;
}

function isTerminating(job: V1Job): boolean {
  const terminating: boolean = Boolean(job.metadata?.deletionTimestamp);

  return terminating;
}

function isExpired(leftMs: number): boolean {
  const expired: boolean = leftMs <= 0;

  return expired;
}

function outcomeOf(err: unknown, signal: AbortSignal): OlderJobsOutcome {
  if (signal.aborted) return 'aborted';

  if (err instanceof OlderJobsTimeoutError) return 'timeout';

  return 'failed';
}

// NOTE: two workers of one ticket push to the same branch, so a run starts only once the older one is gone.
export class OlderJobs {
  constructor(
    private readonly jobs: Pick<JobsRepository, 'listByTicket' | 'delete' | 'labels'>,
    private readonly config: OlderJobsConfig,
    private readonly sleepFn: Sleep = defaultSleep,
  ) {}

  // NOTE: call it right after forge says the run is open; only then is every other run's Job stale.
  async clear(run: RunRequest, signal: AbortSignal): Promise<void> {
    signal.throwIfAborted();

    const jobs: V1Job[] = await this.jobs.listByTicket(run.ticketId);
    const older: V1Job[] = jobs.filter((job: V1Job): boolean => this.isOlder(job, run));

    if (!older.length) return;

    const endTimer: ReturnType<typeof olderJobWaitHistogram.startTimer> =
      olderJobWaitHistogram.startTimer();

    const deadline: number = performance.now() + this.config.maxWaitMs;

    try {
      await this.deleteRunning(older, run, signal);
      await this.waitUntilGone(older, run, deadline, signal);

      endTimer({ outcome: 'gone' });
    } catch (err) {
      const outcome: OlderJobsOutcome = outcomeOf(err, signal);

      endTimer({ outcome });

      throw err;
    }
  }

  private runIdOf(job: V1Job): string | undefined {
    const runId: string | undefined = job.metadata?.labels?.[this.jobs.labels.RUN_ID];

    return runId;
  }

  // NOTE: a finished Job has no pod left that can push, unless it is being deleted.
  private isOlder(job: V1Job, { runId }: RunRequest): boolean {
    const sameRun: boolean = this.runIdOf(job) === runId.toLowerCase();
    const older: boolean = !sameRun && (isTerminating(job) || isJobRunning(job));

    return older;
  }

  private async deleteRunning(older: V1Job[], run: RunRequest, signal: AbortSignal): Promise<void> {
    const { ticketId, runId: newRunId, requestId }: RunRequest = run;
    const running: V1Job[] = older.filter(isJobRunning);

    for (const stale of running) {
      signal.throwIfAborted();

      const job: string = nameOf(stale);
      const oldRunId: string | undefined = this.runIdOf(stale);

      // NOTE: false is a Job already gone (404), which counts as deleted.
      await this.jobs.delete(job);

      olderJobsDeletedCounter.inc();
      logger.info(
        { job, ticketId, oldRunId, newRunId, requestId },
        'Deleted an older worker Job of the ticket',
      );
    }
  }

  // NOTE: never deletes, since a Job that appears during the wait may be of a newer run.
  private async waitUntilGone(
    older: V1Job[],
    run: RunRequest,
    deadline: number,
    signal: AbortSignal,
  ): Promise<void> {
    for (;;) {
      const left: V1Job[] = await this.listLeft(older, run, signal);

      if (!left.length) return;

      const remainingMs: number = deadline - performance.now();
      const leftMs: number = Math.ceil(remainingMs);

      if (isExpired(leftMs)) throw new OlderJobsTimeoutError(left, this.config.maxWaitMs);

      const sleepMs: number = Math.min(OlderJobWait.POLL_INTERVAL_MS, leftMs);

      await this.sleepFn(sleepMs, signal);
    }
  }

  private async listLeft(older: V1Job[], run: RunRequest, signal: AbortSignal): Promise<V1Job[]> {
    signal.throwIfAborted();

    const jobs: V1Job[] = await this.jobs.listByTicket(run.ticketId);
    const listed: (string | undefined)[] = jobs.map(uidOf);
    const uids: Set<string | undefined> = new Set(listed);
    const left: V1Job[] = older.filter((job: V1Job): boolean => {
      const uid: string | undefined = uidOf(job);
      const isListed: boolean = uids.has(uid);

      return isListed;
    });

    // NOTE: an abort that lands as the list answers must not count as gone.
    signal.throwIfAborted();

    return left;
  }
}
