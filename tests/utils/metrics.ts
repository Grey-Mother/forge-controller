import { olderJobsDeletedCounter } from '../../src/runner/runner.metrics';
import { olderJobWaitHistogram } from '../../src/runner/runner.metrics';
import { BlockedBy, waitingGauge } from '../../src/runner/runner.metrics';
import { OlderJobsOutcome } from '../../src/runner/runner.types';
import { Counter, Gauge, Histogram } from 'prom-client';

type GaugeSnapshot = Awaited<ReturnType<Gauge['get']>>;
type GaugeSample = GaugeSnapshot['values'][number];
type CounterSnapshot = Awaited<ReturnType<Counter['get']>>;
type HistogramSnapshot = Awaited<ReturnType<Histogram['get']>>;
type HistogramSample = HistogramSnapshot['values'][number];

// NOTE: how many requests wait on this check now; 0 before the first one ever waited.
export async function waiting(blockedBy: BlockedBy): Promise<number> {
  const metric: GaugeSnapshot = await waitingGauge.get();
  const sample: GaugeSample | undefined = metric.values.find(
    (value: GaugeSample): boolean => value.labels.blocked_by === blockedBy,
  );

  const count: number = sample?.value ?? 0;

  return count;
}

export async function olderJobsDeleted(): Promise<number> {
  const metric: CounterSnapshot = await olderJobsDeletedCounter.get();
  const count: number = metric.values[0].value;

  return count;
}

// NOTE: how many waits ended this way; 0 before the first one.
export async function olderJobWaits(outcome: OlderJobsOutcome): Promise<number> {
  const metric: HistogramSnapshot = await olderJobWaitHistogram.get();
  const counted: string = `${metric.name}_count`;
  const sample: HistogramSample | undefined = metric.values.find(
    ({ metricName, labels }: HistogramSample): boolean =>
      metricName === counted && labels.outcome === outcome,
  );

  const count: number = sample?.value ?? 0;

  return count;
}
