import {
  AdmissionOutcome,
  admissionWaitHistogram,
  BlockedBy,
  waitingGauge,
  workersRunningGauge,
} from './runner.metrics';
import { JobsRepository } from '../integrations/k8s/k8s.jobs';
import { setTimeout as sleep } from 'timers/promises';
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
  /*
    Called every heartbeatIntervalMs for the whole wait, e.g. the Kafka payload.heartbeat(), so the
    consumer stays in its group while it holds the message. It runs on its own timer, not once per
    retry: retry_interval (15s) is longer than the Kafka session timeout (9s), and a failed count
    must heartbeat too. A rejected heartbeat is logged and the timer keeps going.
   */
  heartbeat?: () => Promise<void> | void;
  heartbeatIntervalMs?: number;
}

const DEFAULT_HEARTBEAT_INTERVAL_MS = 1000;

type Sleep = (ms: number, signal?: AbortSignal) => Promise<void>;

const defaultSleep: Sleep = async (ms, signal) => {
  await sleep(ms, undefined, { signal });
};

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
  async waitForCapacity({
    signal,
    heartbeat,
    heartbeatIntervalMs = DEFAULT_HEARTBEAT_INTERVAL_MS,
  }: WaitOptions = {}): Promise<CapacityDecision> {
    const endTimer = admissionWaitHistogram.startTimer();
    const heartbeatTimer: NodeJS.Timeout | undefined = heartbeat
      ? setInterval(() => void beat(heartbeat), heartbeatIntervalMs)
      : undefined;
    let blockedBy: BlockedBy | undefined;
    // Stays 'aborted' unless a decision admits, so a cancelled wait never counts as an admission.
    let outcome: AdmissionOutcome = 'aborted';

    try {
      for (;;) {
        signal?.throwIfAborted();

        const decision: CapacityDecision | undefined = await this.tryCheck();

        if (decision?.admitted) {
          outcome = 'admitted';

          return decision;
        }

        const waitingOn: BlockedBy = decision?.blockedBy ?? 'global';

        if (blockedBy !== waitingOn) {
          if (blockedBy) waitingGauge.set({ blocked_by: blockedBy }, 0);
          waitingGauge.set({ blocked_by: waitingOn }, 1);
          blockedBy = waitingOn;
        }

        if (decision) {
          logger.info(decision, `No capacity; retrying in ${this.config.retryIntervalMs}ms`);
        }

        await this.sleepFn(this.config.retryIntervalMs, signal);
      }
    } finally {
      clearInterval(heartbeatTimer);
      if (blockedBy) waitingGauge.set({ blocked_by: blockedBy }, 0);
      endTimer({ outcome });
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

// A heartbeat rejects routinely (e.g. mid-rebalance) and kafkajs recovers on its own: warn, don't throw.
async function beat(heartbeat: () => Promise<void> | void): Promise<void> {
  try {
    await heartbeat();
  } catch (err) {
    logger.warn({ err }, 'Heartbeat while waiting for capacity failed');
  }
}
