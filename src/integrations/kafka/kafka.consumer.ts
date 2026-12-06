import { EachMessagePayload, Producer, logLevel, Consumer, Kafka } from 'kafkajs';
import { logger } from '../../helpers/logger';
import { env } from '../../helpers/env';
import os from 'os';

type Processor = (message: EachMessagePayload, producer: Producer) => Promise<void> | void;

export class EachMessageConsumer {
  private readonly name: string;
  private readonly topics: string[];
  private readonly processor: Processor;
  private readonly consumer: Consumer;
  private readonly producer: Producer;
  private readonly groupId: string;

  constructor({
    name,
    topics,
    processor,
    groupId,
  }: {
    name: string;
    topics: string[];
    processor: Processor;
    groupId?: string;
  }) {
    this.name = name;
    this.topics = topics;
    this.processor = processor;
    this.groupId = groupId ?? `${env.KAFKA_BASE_GROUP_ID}.${this.name}`;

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
        fromBeginning: false,
      });

      await this.consumer.run({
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
