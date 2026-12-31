import { Counter, Gauge, Histogram, register } from 'prom-client';
import { Commands } from '../helpers/constants';

// Metric names from the design's "Configuration and metrics" table.
const Names = {
  WORKERS_RUNNING: 'forge_runner_workers_running',
  WAITING: 'forge_runner_waiting',
  ADMISSION_WAIT_SECONDS: 'forge_runner_admission_wait_seconds',
  TICKETS_NOT_FOUND: 'forge_runner_tickets_not_found_total',
  MESSAGES_MALFORMED: 'forge_runner_messages_malformed_total',
  FLOW_FAILURES: 'forge_runner_flow_failures_total',
  COMMANDS: 'forge_runner_commands_total',
  OLDER_JOBS_DELETED: 'forge_runner_older_jobs_deleted_total',
  OLDER_JOB_WAIT_SECONDS: 'forge_runner_older_job_wait_seconds',
} as const;

// global: no room under max_workers. k8s: the running-Job count failed (Kubernetes API).
// forge_api: the ticket check or the run check got no answer. budget: the budget check said no or got no answer.
export type BlockedBy = 'global' | 'k8s' | 'forge_api' | 'budget';

export type WaitingLabels = { blocked_by: BlockedBy };

export type AdmissionOutcome = 'admitted' | 'aborted';

export const workersRunningGauge: Gauge =
  (register.getSingleMetric(Names.WORKERS_RUNNING) as Gauge) ||
  new Gauge({
    name: Names.WORKERS_RUNNING,
    help: 'Running worker Jobs, as last counted by the capacity check',
  });

export const waitingGauge: Gauge =
  (register.getSingleMetric(Names.WAITING) as Gauge) ||
  new Gauge({
    name: Names.WAITING,
    help: 'Requests the controller is holding, labelled with the check they wait on',
    labelNames: ['blocked_by'],
  });

export const admissionWaitHistogram: Histogram =
  (register.getSingleMetric(Names.ADMISSION_WAIT_SECONDS) as Histogram) ||
  new Histogram({
    name: Names.ADMISSION_WAIT_SECONDS,
    help: 'Time in seconds a request waited for capacity, labelled admitted or aborted',
    labelNames: ['outcome'],
    buckets: [0, 1, 5, 15, 30, 60, 120, 300, 600, 1800, 3600],
  });

export const ticketsNotFoundCounter: Counter =
  (register.getSingleMetric(Names.TICKETS_NOT_FOUND) as Counter) ||
  new Counter({
    name: Names.TICKETS_NOT_FOUND,
    help: 'Requests dropped because forge-api has no such ticket',
  });

export const messagesMalformedCounter: Counter =
  (register.getSingleMetric(Names.MESSAGES_MALFORMED) as Counter) ||
  new Counter({
    name: Names.MESSAGES_MALFORMED,
    help: 'station.requested messages dropped because they could not be parsed',
    labelNames: ['reason'],
  });

export const flowFailuresCounter: Counter =
  (register.getSingleMetric(Names.FLOW_FAILURES) as Counter) ||
  new Counter({
    name: Names.FLOW_FAILURES,
    help: 'station.requested flows that failed (not stopped); the message is redelivered',
  });

export const commandsCounter: Counter =
  (register.getSingleMetric(Names.COMMANDS) as Counter) ||
  new Counter({
    name: Names.COMMANDS,
    help: 'Station commands handled, labelled with the command type and its result',
    labelNames: ['type', 'result'],
  });

export const olderJobsDeletedCounter: Counter =
  (register.getSingleMetric(Names.OLDER_JOBS_DELETED) as Counter) ||
  new Counter({
    name: Names.OLDER_JOBS_DELETED,
    help: 'Running worker Jobs deleted because a new run of their ticket was requested',
  });

export const olderJobWaitHistogram: Histogram =
  (register.getSingleMetric(Names.OLDER_JOB_WAIT_SECONDS) as Histogram) ||
  new Histogram({
    name: Names.OLDER_JOB_WAIT_SECONDS,
    help: "Time in seconds a request waited for its ticket's older worker Jobs to be gone, labelled gone, timeout, aborted or failed",
    labelNames: ['outcome'],
    buckets: [1, 5, 15, 30, 60, 90, 120, 150, 300],
  });

for (const labels of Commands.OUTCOMES) commandsCounter.inc(labels, 0);
