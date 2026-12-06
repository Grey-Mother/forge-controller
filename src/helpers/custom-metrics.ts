import { Counter, Histogram, register } from 'prom-client';
import { KafkaContext } from './utils';
import { Common } from './constants';

export type EndFn = (labels?: Record<string, string | number>) => number;

const eventsCounter: Counter =
  (register.getSingleMetric(Common.CUSTOM_METRICS.PROCESSED_EVENTS_TOTAL_COUNTER) as Counter) ||
  new Counter({
    name: Common.CUSTOM_METRICS.PROCESSED_EVENTS_TOTAL_COUNTER,
    help: 'Counts processed events',
    labelNames: ['consumer_name', 'topic'],
  });

const eventDurationHistogram: Histogram =
  (register.getSingleMetric(
    Common.CUSTOM_METRICS.EVENT_PROCESSING_DURATION_SECONDS_HISTOGRAM,
  ) as Histogram) ||
  new Histogram({
    name: Common.CUSTOM_METRICS.EVENT_PROCESSING_DURATION_SECONDS_HISTOGRAM,
    help: 'Event processing time in seconds',
    labelNames: ['consumer_name', 'topic'],
    buckets: [0.1, 0.25, 0.5, 1, 2, 3, 4, 5, 10],
  });

const msgSizeHistogram: Histogram =
  (register.getSingleMetric(Common.CUSTOM_METRICS.CONSUMER_MESSAGE_SIZE_BYTES) as Histogram) ||
  new Histogram({
    name: Common.CUSTOM_METRICS.CONSUMER_MESSAGE_SIZE_BYTES,
    help: 'Distribution of consumed message sizes (in bytes)',
    labelNames: ['consumer_name', 'topic'],
    buckets: [1000, 5000, 10000, 100000, 500000, 1000000],
  });

function incEventsCounter(consumerName: string, topic: string, value: number = 1): void {
  eventsCounter.inc({ consumer_name: consumerName, topic }, value);
}

function startEventTimer(ctx: KafkaContext): EndFn {
  const { consumer_name, topic } = ctx;

  return eventDurationHistogram.startTimer({ consumer_name, topic });
}

function observeMsgSizeHistogram(consumerName: string, topic: string, msgSize: number): void {
  msgSizeHistogram.observe({ consumer_name: consumerName, topic }, msgSize);
}

export { incEventsCounter, startEventTimer, observeMsgSizeHistogram };
