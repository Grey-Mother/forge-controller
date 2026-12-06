import { Consumer, EachMessagePayload, Kafka, KafkaMessage, logLevel } from 'kafkajs';
import { randomUUID } from 'crypto';

/**
 * Wait for a message matching the predicate, with timeout.
 * Consumer is automatically disconnected when the message is found or timeout is reached.
 */
export async function waitForKafkaMessage({
  predicate,
  headerPredicate,
  topic,
  timeoutMs = 10000,
  fromBeginning = true,
}: {
  predicate: (message: string | undefined) => boolean;
  headerPredicate?: (headers: KafkaMessage['headers']) => boolean;
  topic: string;
  timeoutMs?: number;
  fromBeginning?: boolean;
}): Promise<KafkaMessage> {
  const kafka = new Kafka({
    clientId: randomUUID(),
    brokers: process.env.KAFKA_HOST!.split(','),
    logLevel: logLevel.ERROR,
  });

  const consumer: Consumer = kafka.consumer({
    groupId: randomUUID(),
  });

  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning });

  return new Promise<any>(
    (
      resolve: (value: KafkaMessage | PromiseLike<KafkaMessage>) => void,
      reject: (reason?: any) => void,
    ) => {
      // Settle the outer promise even if teardown fails — a rejected disconnect must not swallow
      // the result, which would hang the test until vitest's own timeout and hide the real cause.
      const disconnectThen = (settle: () => void): void => {
        consumer
          .disconnect()
          .catch((err: unknown) => {
            console.warn('Consumer disconnect failed during teardown:', err);
          })
          .finally(settle);
      };

      const timeout: NodeJS.Timeout = setTimeout(() => {
        const error: Error = new Error(`Timeout: No matching message found within ${timeoutMs}ms`);

        disconnectThen(() => reject(error));
      }, timeoutMs);

      consumer
        .run({
          eachMessage: async ({ message }: EachMessagePayload) => {
            const msg: string | undefined = message?.value?.toString();
            const isMatch: boolean =
              predicate(msg) && (!headerPredicate || headerPredicate(message.headers));

            if (isMatch) {
              clearTimeout(timeout);

              const parsed: any = JSON.parse(msg!);
              setImmediate(() => disconnectThen(() => resolve(parsed)));
            }
          },
        })
        .catch(reject);
    },
  );
}
