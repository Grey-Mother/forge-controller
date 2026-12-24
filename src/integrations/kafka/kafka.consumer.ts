import { EachMessagePayload, Producer, logLevel, Consumer, Kafka } from 'kafkajs';
import { logger } from '../../helpers/logger';
import { env } from '../../helpers/env';
import { shutdownOnFailure } from '../../helpers/graceful-shutdown';
import os from 'os';
import { performance } from 'perf_hooks';

// How long a fetch waits for messages (kafkajs's default). kafkajs heartbeats between fetches, so
// an idle member can go this long past its heartbeat interval without one.
export const FETCH_MAX_WAIT_MS = 5000;

type Processor = (message: EachMessagePayload, producer: Producer) => Promise<void> | void;

// The error types kafkajs's runner answers by rejoining the group (runner.js: isRebalancing, and
// UNKNOWN_MEMBER_ID, which rejoins as a new member).
const REJOIN_TYPES: ReadonlySet<string> = new Set([
  'REBALANCE_IN_PROGRESS',
  'NOT_COORDINATOR_FOR_GROUP',
  'ILLEGAL_GENERATION',
  'UNKNOWN_MEMBER_ID',
]);

// kafkajs protocol errors carry their Kafka error name in `type`.
function errorType(err: unknown): string | undefined {
  return err instanceof Error && 'type' in err && typeof err.type === 'string'
    ? err.type
    : undefined;
}

/** Whether kafkajs answers `err` by rejoining: this member no longer owns its partitions. */
export function isRejoinError(err: unknown): boolean {
  return REJOIN_TYPES.has(errorType(err) ?? '');
}

// The first error in `err`'s cause chain that kafkajs's runner rejoins on, if any.
function rejoinCause(err: unknown): Error | undefined {
  for (let e: unknown = err, depth = 0; e instanceof Error && depth < 10; depth += 1) {
    if (isRejoinError(e)) return e;

    e = e.cause;
  }

  return undefined;
}

export class EachMessageConsumer {
  private readonly name: string;
  private readonly topics: string[];
  private readonly processor: Processor;
  private readonly consumer: Consumer;
  private readonly producer: Producer;
  private readonly groupId: string;
  private readonly autoCommit: boolean;
  private readonly fromBeginning: boolean;
  // Monotonic time of the last answered heartbeat or join; kafkajs emits HEARTBEAT only for a
  // heartbeat the broker answered, not for a heartbeat() call it skipped as too early.
  private lastHeartbeatAt: number = performance.now();
  private assignment: Record<string, number[]> = {};

  constructor({
    name,
    topics,
    processor,
    groupId,
    autoCommit = true,
    fromBeginning = false,
  }: {
    name: string;
    topics: string[];
    processor: Processor;
    groupId?: string;
    // false: nothing is committed unless the processor calls commit().
    autoCommit?: boolean;
    // Where a group with no committed offset starts: true reads the whole topic, false only what comes next.
    fromBeginning?: boolean;
  }) {
    this.name = name;
    this.topics = topics;
    this.processor = processor;
    this.groupId = groupId ?? `${env.KAFKA_BASE_GROUP_ID}.${this.name}`;
    this.autoCommit = autoCommit;
    this.fromBeginning = fromBeginning;

    const { consumer, producer } = this.getConsumerProducer();

    this.consumer = consumer;
    this.producer = producer;
  }

  async run(): Promise<void> {
    try {
      logger.info(`Running '${this.name}' consumer which listens to [${this.topics.join(',')}]`);

      await this.producer.connect();
      await this.consumer.connect();
      await this.consumer.subscribe({
        topics: this.topics,
        fromBeginning: this.fromBeginning,
      });

      /*
        A crash kafkajs will not restart from stops consumption for good while the pod still looks
        healthy. Exit, so Kubernetes restarts the pod; one it restarts from is only logged.
       */
      // kafkajs keeps one event emitter per consumer, so these survive its crash-restarts.
      this.consumer.on(this.consumer.events.HEARTBEAT, () => {
        this.lastHeartbeatAt = performance.now();
      });
      this.consumer.on(this.consumer.events.GROUP_JOIN, ({ payload }) => {
        this.lastHeartbeatAt = performance.now();
        this.assignment = payload.memberAssignment;
      });

      this.consumer.on(this.consumer.events.CRASH, ({ payload }) => {
        logger.error(
          { err: payload.error, restart: payload.restart },
          `'${this.name}' consumer crashed`,
        );

        // kafkajs will not restart it: shut the whole process down gracefully, so Kubernetes
        // restarts the pod with the other clients closed.
        if (!payload.restart) shutdownOnFailure(`'${this.name}' consumer crashed for good`);
      });

      await this.consumer.run({
        autoCommit: this.autoCommit,
        // One message at a time across all partitions.
        partitionsConsumedConcurrently: 1,
        eachMessage: async (payload: EachMessagePayload) => this.processor(payload, this.producer),
      });
    } catch (err) {
      logger.error({ err }, `Encountered an unexpected error in '${this.name}' consumer...`);

      throw err;
    }
  }

  async shutdown(): Promise<void> {
    if (this.consumer) {
      logger.info(`Shutting down '${this.name}' consumer...`);

      await this.consumer.disconnect();
    }

    if (this.producer) {
      logger.info(`Shutting down '${this.name}' producer...`);

      await this.producer.disconnect();
    }
  }

  /**
   * Marks the message at `offset` done: Kafka stores the next offset to read.
   *
   * consumer.commitOffsets runs in a kafkajs retrier, which wraps a group error (the member was
   * evicted, a rebalance started) in an error kafkajs's runner does not recognise, and the consumer
   * would then crash instead of rejoining. Rethrow the group error itself, so it rejoins.
   */
  async commit(topic: string, partition: number, offset: string): Promise<void> {
    try {
      await this.consumer.commitOffsets([
        { topic, partition, offset: (BigInt(offset) + 1n).toString() },
      ]);
    } catch (err) {
      throw rejoinCause(err) ?? err;
    }
  }

  // Milliseconds since the broker last answered a heartbeat or a join of this member.
  msSinceHeartbeat(): number {
    return performance.now() - this.lastHeartbeatAt;
  }

  // Whether the group's latest assignment, from the last join, gives this member the partition.
  isAssigned(topic: string, partition: number): boolean {
    return this.assignment[topic]?.includes(partition) ?? false;
  }

  pause(topic: string, partition: number): void {
    this.consumer.pause([{ topic, partitions: [partition] }]);
  }

  resume(topic: string, partition: number): void {
    this.consumer.resume([{ topic, partitions: [partition] }]);
  }

  getName(): string {
    return this.name;
  }

  private getConsumerProducer(): { consumer: Consumer; producer: Producer } {
    // Extracts the unique pod hash suffix from the hostname (e.g. "82w52")
    const podSuffix = os.hostname().split('-').pop() as string;
    const clientId = `${this.groupId}-${podSuffix}`;
    const kafka = new Kafka({
      clientId,
      brokers: env.KAFKA_HOST.split(','),
      logLevel: logLevel.INFO,
    });

    return {
      consumer: kafka.consumer({
        groupId: this.groupId,
        sessionTimeout: env.KAFKA_SESSION_TIMEOUT,
        heartbeatInterval: env.KAFKA_IDLE_HEARTBEAT_INTERVAL,
        maxWaitTimeInMs: FETCH_MAX_WAIT_MS,
      }),
      producer: kafka.producer(),
    };
  }
}
