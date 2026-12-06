import { V1Job } from '@kubernetes/client-node';

const PREFIX: string = 'forge.ludeo.com';

// Labels every worker Job carries. The running-Job count and the dashboards read these.
export const Labels = {
  MANAGED_BY: `${PREFIX}/managed-by`,
  RUN_ID: `${PREFIX}/run-id`,
  TICKET: `${PREFIX}/ticket`,
  STATION: `${PREFIX}/station`,
  REPO: `${PREFIX}/repo`,
  TIER: `${PREFIX}/tier`,
  SEAT: `${PREFIX}/seat`,
  // Set by Kubernetes on every pod a Job creates.
  JOB_NAME: 'batch.kubernetes.io/job-name',
} as const;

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
