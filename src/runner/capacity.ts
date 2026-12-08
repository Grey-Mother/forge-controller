import {
  admissionWaitHistogram,
  BlockedBy,
  waitingGauge,
  workersRunningGauge,
} from './runner.metrics';
import { JobsRepository } from '../integrations/k8s/k8s.jobs';
import { defaultSleep, Sleep } from './sleep';
import { logger } from '../helpers/logger';

export interface CapacityConfig {
  maxWorkers: number;
  retryIntervalMs: number;
}

export interface CapacityDecision {
  admitted: boolean;
  running: number;
  maxWorkers: number;
  blockedBy?: BlockedBy;
}

export interface WaitOptions {
  // Aborts the wait (shutdown, rebalance). The pending sleep rejects with an AbortError.
  signal?: AbortSignal;
  // Runs before every sleep, e.g. to heartbeat Kafka so the held message is not redelivered.
  onWait?: (decision: CapacityDecision) => Promise<void> | void;
}

/**
 * The capacity check from the design: a Job is created only when the running worker Jobs are
 * below max_workers. Kubernetes is the count, so there is no state here.
 *
 * max_workers is a soft limit. Replicas check without coordinating, so two of them can see the
 * same free slot and both create a Job: the count can briefly exceed max_workers by at most one
 * Job per replica. Duplicates of the same run are still impossible (the Job name is the run).
 */
export class CapacityGate {
  constructor(
    private readonly jobs: Pick<JobsRepository, 'countRunning'>,
    private readonly config: CapacityConfig,
    private readonly sleepFn: Sleep = defaultSleep,
  ) {}

  get retryIntervalMs(): number {
    return this.config.retryIntervalMs;
  }

  async check(): Promise<CapacityDecision> {
    const { maxWorkers } = this.config;
    const running: number = await this.jobs.countRunning();

    workersRunningGauge.set(running);

    if (running < maxWorkers) return { admitted: true, running, maxWorkers };

    return { admitted: false, running, maxWorkers, blockedBy: 'global' };
  }

  /**
   * Checks, and while there is no room sleeps retry_interval and checks again. Resolves with the
   * admitting decision. A failed count also waits: no Job is created without an answer.
   */
  async waitForCapacity({ signal, onWait }: WaitOptions = {}): Promise<CapacityDecision> {
    const endTimer = admissionWaitHistogram.startTimer();
    let blockedBy: BlockedBy | undefined;

    try {
      for (;;) {
        signal?.throwIfAborted();

        const decision: CapacityDecision | undefined = await this.tryCheck();

        if (decision?.admitted) {
          endTimer();

          return decision;
        }

        // No decision means the count failed: waiting on the Kubernetes API, not on a full cluster.
        const waitingOn: BlockedBy = decision ? (decision.blockedBy ?? 'global') : 'k8s';

        // A count, not a flag: several messages can wait at once (one per partition).
        if (blockedBy !== waitingOn) {
          if (blockedBy) waitingGauge.dec({ blocked_by: blockedBy });
          waitingGauge.inc({ blocked_by: waitingOn });
          blockedBy = waitingOn;
        }

        if (decision) {
          logger.info(decision, `No capacity; retrying in ${this.config.retryIntervalMs}ms`);
          await onWait?.(decision);
        }

        await this.sleepFn(this.config.retryIntervalMs, signal);
      }
    } finally {
      if (blockedBy) waitingGauge.dec({ blocked_by: blockedBy });
    }
  }

  private async tryCheck(): Promise<CapacityDecision | undefined> {
    try {
      return await this.check();
    } catch (err) {
      logger.error({ err }, `Capacity check failed; retrying in ${this.config.retryIntervalMs}ms`);

      return undefined;
    }
  }
}
