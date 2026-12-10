import { EachMessagePayload } from 'kafkajs';
import { EachMessageConsumer } from '../integrations/kafka/kafka.consumer';
import { Client } from '../helpers/graceful-shutdown';
import { messagesMalformedCounter } from './runner.metrics';
import { parseStationRequested, StationRequested } from './station.message';
import { logger } from '../helpers/logger';

export interface FlowContext {
  // The message's topic-partition-offset; sent to forge-api as X-Request-Id and logged.
  requestId: string;
  // Fires on shutdown or when this replica loses the partition. The flow must stop waiting.
  signal: AbortSignal;
}

/**
 * The Runner Controller flow for one valid message. Resolving means the message is done (dropped,
 * or its Job exists) and its offset is committed. Rejecting means nothing is committed.
 */
export type StationFlow = (message: StationRequested, ctx: FlowContext) => Promise<void>;

type Commit = EachMessageConsumer['commit'];

interface StationHandlerConfig {
  // KAFKA_IDLE_HEARTBEAT_INTERVAL: the rate kafkajs sends heartbeats at.
  heartbeatIntervalMs: number;
  // KAFKA_SESSION_TIMEOUT: with no heartbeat for this long, the broker has evicted this member.
  sessionTimeoutMs: number;
}

// kafkajs drops a heartbeat() that comes before heartbeatIntervalMs has passed since the last one
// came back. Ticking at exactly that interval would skip every other tick, so tick faster.
const MIN_TICK_MS = 250;

// The errors kafkajs itself treats as "this member no longer owns its partitions".
const REBALANCE_ERRORS: ReadonlySet<string> = new Set([
  'REBALANCE_IN_PROGRESS',
  'NOT_COORDINATOR_FOR_GROUP',
  'ILLEGAL_GENERATION',
  'UNKNOWN_MEMBER_ID',
]);

function isRebalance(err: unknown): boolean {
  return REBALANCE_ERRORS.has((err as { type?: string } | undefined)?.type ?? '');
}

/**
 * Step 1 (Take) of the Runner Controller flows. Messages arrive one at a time with autoCommit off.
 *
 * - Malformed: logged, counted and committed; it can never succeed.
 * - Valid: handed to the flow while a heartbeat keeps the group membership alive. The offset is
 *   committed only after the flow resolves.
 * - The flow rejects, or is stopped by shutdown or a rebalance: nothing is committed and the error
 *   is rethrown. Returning normally would let kafkajs move past the message, and the next commit
 *   would then cover it without its Job ever being created.
 */
export class StationRequestedHandler {
  private readonly stopping: AbortController = new AbortController();

  constructor(
    private readonly flow: StationFlow,
    private readonly commit: Commit,
    private readonly config: StationHandlerConfig,
  ) {}

  // Stops the in-flight flow on shutdown, so the consumer can disconnect without committing it.
  stop(): void {
    this.stopping.abort(new Error('consumer is shutting down'));
  }

  async handle(payload: EachMessagePayload): Promise<void> {
    const { topic, partition, message } = payload;
    const log = { topic, partition, offset: message.offset };
    const parsed = parseStationRequested(message.value);

    if (!parsed.success) {
      messagesMalformedCounter.inc({ reason: parsed.reason });
      logger.error(
        { ...log, reason: parsed.reason, detail: parsed.detail },
        'Malformed station.requested message; dropping it',
      );
      await this.commit(topic, partition, message.offset);

      return;
    }

    const { run_id: runId, ticket_key: ticket, station, attempt } = parsed.data;
    const requestId = `${topic}-${partition}-${message.offset}`;
    const lostPartition: AbortController = new AbortController();
    const signal: AbortSignal = AbortSignal.any([this.stopping.signal, lostPartition.signal]);
    const { heartbeatIntervalMs, sessionTimeoutMs } = this.config;
    // kafkajs's heartbeat() resolves without sending anything within heartbeatIntervalMs of its last
    // success, so a resolved call only proves a real heartbeat up to that long before. Give up one
    // interval early, before the broker can have handed the partition to another replica.
    const lostAfterMs: number = Math.max(0, sessionTimeoutMs - heartbeatIntervalMs);
    let lastBeat: number = Date.now();
    let lastError: unknown;
    // One heartbeat at a time: a slow broker would otherwise pile up a request every tick.
    let beating: boolean = false;
    const heartbeat: NodeJS.Timeout = setInterval(
      (): void => {
        if (lostPartition.signal.aborted) return;

        // Checked on every tick, not only when a heartbeat fails: a broker that stops answering
        // fails a request only at kafkajs's requestTimeout, which can be past the session timeout.
        if (Date.now() - lastBeat >= lostAfterMs) {
          logger.error(
            { ...log, ticket, err: lastError, lostAfterMs },
            'No heartbeat for nearly a session; stopping the flow',
          );
          lostPartition.abort(
            lastError ?? new Error(`No heartbeat answered for ${lostAfterMs}ms; partition lost`),
          );

          return;
        }

        if (beating) return;

        beating = true;
        payload
          .heartbeat()
          .then(
            (): void => {
              lastBeat = Date.now();
              lastError = undefined;
            },
            (err: unknown): void => {
              if (isRebalance(err)) {
                logger.warn(
                  { ...log, ticket, err },
                  'Partition revoked mid-flow; stopping the flow',
                );
                lostPartition.abort(err);

                return;
              }

              // kafkajs retries on its own; a single missed heartbeat is not fatal. The next tick
              // stops the flow once heartbeats have failed for nearly a session.
              lastError = err;
              logger.warn({ ...log, ticket, err }, 'Heartbeat failed while the flow waits');
            },
          )
          .finally((): void => {
            beating = false;
          });
      },
      Math.max(MIN_TICK_MS, Math.floor(heartbeatIntervalMs / 3)),
    );

    try {
      await this.flow(parsed.data, { requestId, signal });
    } catch (err) {
      if (signal.aborted) {
        logger.info({ ...log, ticket }, 'Flow stopped before it finished; offset not committed');

        // The abort reason itself (a kafkajs rebalance error, or shutdown), not the AbortError a
        // pending sleep wraps it in: kafkajs rejoins at once only when it sees its own error.
        throw signal.reason;
      }

      logger.error({ ...log, ticket, err }, 'Flow failed; offset not committed');

      throw err;
    } finally {
      clearInterval(heartbeat);
    }

    // The flow finished, but shutdown or a lost partition came first: another replica may already
    // own the message, so leave it uncommitted for whoever does.
    if (signal.aborted) {
      logger.info({ ...log, ticket }, 'Flow finished after it was stopped; offset not committed');

      throw signal.reason;
    }

    // kafkajs skips a commit silently once it is stopping; the message is then redelivered.
    await this.commit(topic, partition, message.offset);
    logger.info(
      { ...log, runId, ticket, station, attempt },
      'station.requested offset commit sent',
    );
  }
}

interface StationConsumerOptions extends StationHandlerConfig {
  topic: string;
  flow: StationFlow;
}

/** Builds the `station.requested` consumer: manual commits, one message at a time. */
export function createStationConsumer({
  topic,
  flow,
  heartbeatIntervalMs,
  sessionTimeoutMs,
}: StationConsumerOptions): { run(): Promise<void> } & Client {
  // The handler commits through the consumer, which is created right after it.
  const handler: StationRequestedHandler = new StationRequestedHandler(
    flow,
    (t, p, o) => consumer.commit(t, p, o),
    { heartbeatIntervalMs, sessionTimeoutMs },
  );
  const consumer: EachMessageConsumer = new EachMessageConsumer({
    name: 'station-requested',
    topics: [topic],
    autoCommit: false,
    // A work queue: a new group (first deploy, a new group id, expired offsets) must not skip the
    // requests already on the topic.
    fromBeginning: true,
    processor: (payload: EachMessagePayload) => handler.handle(payload),
  });

  return {
    // Before the Kubernetes client (5): the in-flight flow may still be using it.
    shutdownPriority: 1,
    run: () => consumer.run(),
    close: async (): Promise<void> => {
      handler.stop();
      await consumer.shutdown();
    },
  };
}
