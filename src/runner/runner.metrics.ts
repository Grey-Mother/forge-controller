import { Gauge, Histogram, register } from 'prom-client';

// Metric names from the design's "Configuration and metrics" table.
const Names = {
  WORKERS_RUNNING: 'forge_runner_workers_running',
  WAITING: 'forge_runner_waiting',
  ADMISSION_WAIT_SECONDS: 'forge_runner_admission_wait_seconds',
} as const;

export type BlockedBy = 'global';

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
    help: '1 while the controller holds a request for lack of room, labelled with the blocking check',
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
