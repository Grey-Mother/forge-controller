import { BlockedBy, waitingGauge } from '../../src/runner/runner.metrics';
import { Gauge } from 'prom-client';

type GaugeSnapshot = Awaited<ReturnType<Gauge['get']>>;
type GaugeSample = GaugeSnapshot['values'][number];

// NOTE: how many requests wait on this check now; 0 before the first one ever waited.
export async function waiting(blockedBy: BlockedBy): Promise<number> {
  const metric: GaugeSnapshot = await waitingGauge.get();
  const sample: GaugeSample | undefined = metric.values.find(
    (value: GaugeSample): boolean => value.labels.blocked_by === blockedBy,
  );

  const count: number = sample?.value ?? 0;

  return count;
}
