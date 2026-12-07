import { EachMessagePayload, IHeaders, KafkaMessage } from 'kafkajs';
import { Http2ServerRequest, Http2ServerResponse } from 'http2';
import { IncomingMessage, ServerResponse } from 'http';
import { logger } from './logger';

export interface KafkaContext {
  consumer_name: string;
  topic: string;
  partition: number;
  offset: string;
  headers: Record<string, string | undefined>;
}

export function exit(code: number): void {
  process.exitCode = code;
  process.exit();
}

export type Callback = (
  req: IncomingMessage | Http2ServerRequest,
  res: ServerResponse | Http2ServerResponse,
) => Promise<void>;

function parseKafkaHeaders(headers: IHeaders | undefined): Record<string, string | undefined> {
  return Object.fromEntries(
    Object.entries(headers ?? {}).map(([k, v]) => {
      if (Array.isArray(v)) {
        return [k, v.map((x) => (Buffer.isBuffer(x) ? x.toString() : x)).join(',')];
      }

      if (Buffer.isBuffer(v)) {
        return [k, v.toString()];
      }

      return [k, v as string | undefined];
    }),
  );
}

export function getKafkaContext(consumerName: string, payload: EachMessagePayload): KafkaContext {
  const { topic, partition, message } = payload;
  const headers: Record<string, string | undefined> = parseKafkaHeaders(message?.headers);
  const ctx: KafkaContext = {
    consumer_name: consumerName,
    topic,
    partition,
    offset: message?.offset,
    headers,
  };

  return ctx;
}

export function setHeartbeatInterval(
  ctx: KafkaContext,
  payload: EachMessagePayload,
): NodeJS.Timeout {
  return setInterval(() => {
    logger.debug({ ctx }, 'Mid-process heartbeat to keep consumer alive');

    /*
      A heartbeat rejects routinely — most often mid-rebalance, when the group has already revoked
      this member. kafkajs recovers on its own, so log at warn and keep the interval running. Left
      unhandled this surfaces as an unhandledRejection, which app.ts logs at fatal.
     */
    payload.heartbeat().catch((err: unknown) => {
      logger.warn({ err, ctx }, 'Mid-process heartbeat failed...');
    });
  }, 1000);
}

export function KafkaSafeParse<T = unknown>(
  ctx: KafkaContext,
  message: KafkaMessage,
): T | undefined {
  try {
    if (!message?.value) {
      logger.warn({ ctx }, 'Kafka message has no value...');

      return;
    }

    const value: string = message.value.toString();

    const object: T = JSON.parse(value) as T;

    return object;
  } catch (error) {
    logger.error({ ctx, err: error }, 'Failed to parse Kafka message as JSON');
  }
}
