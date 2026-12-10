import { EachMessagePayload, Producer, logLevel, Consumer, Kafka } from 'kafkajs';
import { logger } from '../../helpers/logger';
import { env } from '../../helpers/env';
import { exit } from '../../helpers/utils';
import os from 'os';

type Processor = (message: EachMessagePayload, producer: Producer) => Promise<void> | void;

export class EachMessageConsumer {
  private readonly name: string;
  private readonly topics: string[];
  private readonly processor: Processor;
  private readonly consumer: Consumer;
  private readonly producer: Producer;
  private readonly groupId: string;
  private readonly autoCommit: boolean;
  private readonly fromBeginning: boolean;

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
    // Where a group with no committed offset starts: true reads the topic from its start, false
    // only messages sent from now on. A group with a committed offset always resumes from it.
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
      this.consumer.on(this.consumer.events.CRASH, ({ payload }) => {
        logger.error(
          { err: payload.error, restart: payload.restart },
          `'${this.name}' consumer crashed`,
        );

        if (!payload.restart) exit(1);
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

  // Marks the message at `offset` done: Kafka stores the next offset to read.
  async commit(topic: string, partition: number, offset: string): Promise<void> {
    await this.consumer.commitOffsets([
      { topic, partition, offset: (BigInt(offset) + 1n).toString() },
    ]);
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
      }),
      producer: kafka.producer(),
    };
  }
}
