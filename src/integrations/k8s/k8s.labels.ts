import { V1Job } from '@kubernetes/client-node';

// Set by Kubernetes on every pod a Job creates.
export const JOB_NAME_LABEL: string = 'batch.kubernetes.io/job-name';

/**
 * Label keys every worker Job carries, under a configurable prefix (K8S_LABEL_PREFIX).
 * The running-Job count and the dashboards read these.
 */
export function labelKeys(prefix: string) {
  return {
    MANAGED_BY: `${prefix}/managed-by`,
    RUN_ID: `${prefix}/run-id`,
    TICKET: `${prefix}/ticket`,
    TICKET_ID: `${prefix}/ticket-id`,
    STATION: `${prefix}/station`,
    REPO: `${prefix}/repo`,
    TIER: `${prefix}/tier`,
    SEAT: `${prefix}/seat`,
  } as const;
}

export type LabelKeys = ReturnType<typeof labelKeys>;

const FINISHED_CONDITIONS: ReadonlySet<string> = new Set(['Complete', 'Failed']);

/**
 * A Job counts as running until it has the Complete or Failed condition, or is being deleted.
 * A Job whose pod is still pending counts too: it is already waiting for a node.
 */
export function isJobRunning(job: V1Job): boolean {
  if (job.metadata?.deletionTimestamp) return false;

  return !(job.status?.conditions ?? []).some(
    (condition) => FINISHED_CONDITIONS.has(condition.type) && condition.status === 'True',
  );
}

export function selectorFor(labels: Record<string, string>): string {
  return Object.entries(labels)
    .map(([key, value]) => `${key}=${value}`)
    .join(',');
}
