import { EachMessagePayload, KafkaJSError, KafkaJSErrorMetadata } from 'kafkajs';
import {
  EachMessageConsumer,
  FETCH_MAX_WAIT_MS,
  isRejoinError,
} from '../integrations/kafka/kafka.consumer';
import { abortReason } from '../helpers/abort';
import { flowFailuresCounter, messagesMalformedCounter } from './runner.metrics';
import { StationParseFailure, MALFORMED_REASONS, isOnAiPlan } from './station.message';
import { parseStationRequested, StationParseResult } from './station.message';
import { StationConsumerRole, StationConsumer } from './runner.types';
import { StationConsumers } from '../helpers/constants';
import { StationRequested } from './station.message';
import { logger } from '../helpers/logger';

// Every reason exported at 0 from the start, so an alert on increase() sees the first drop.
for (const reason of MALFORMED_REASONS) messagesMalformedCounter.inc({ reason }, 0);

// NOTE: two groups, so a LiteLLM run that waits for budget does not hold up a run on a plan.
export const GATEWAY_ROLE: StationConsumerRole = {
  name: StationConsumers.GATEWAY,
  takes: (message: StationRequested): boolean => !isOnAiPlan(message),
  reportsMalformed: true,
  fromBeginning: false,
};

export const PLAN_ROLE: StationConsumerRole = {
  name: StationConsumers.PLAN,
  takes: isOnAiPlan,
  reportsMalformed: false,
  // NOTE: from the end, a restart before the first commit would skip runs; an ended run read again just stops
  fromBeginning: true,
};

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

// What the handler needs to know about this member of the consumer group.
export interface GroupMembership {
  // Milliseconds since the broker last answered a heartbeat (or join) of this member.
  msSinceHeartbeat(): number;
  // Whether the group's latest assignment gives this member the partition.
  isAssigned(topic: string, partition: number): boolean;
}

interface HeartbeatConfig {
  // KAFKA_IDLE_HEARTBEAT_INTERVAL: the rate kafkajs sends heartbeats at.
  heartbeatIntervalMs: number;
  // KAFKA_SESSION_TIMEOUT: with no heartbeat for this long, the broker has evicted this member.
  sessionTimeoutMs: number;
}

interface StationHandlerConfig extends HeartbeatConfig {
  role: StationConsumerRole;
}

// kafkajs drops a heartbeat() that comes before heartbeatIntervalMs has passed since the last one
// came back. Ticking at exactly that interval would skip every other tick, so tick faster.
const MIN_TICK_MS = 250;

export interface HeartbeatTiming {
  // How often the handler checks the membership and calls heartbeat().
  tickMs: number;
  // With no answered heartbeat for this long, the flow stops: the broker evicts the member at the
  // session timeout, and the check runs once a tick, so this leaves two ticks of margin.
  lostAfterMs: number;
}

/**
 * The handler's timing for these Kafka settings. Throws when the cutoff is shorter than a healthy
 * gap between answered heartbeats, which would stop flows on a healthy broker. That gap is up to
 * one interval plus a fetch wait before a message (kafkajs heartbeats between fetches), and one
 * interval plus a tick while a flow waits; two ticks more cover the request and the check.
 */
export function heartbeatTiming({
  heartbeatIntervalMs,
  sessionTimeoutMs,
}: HeartbeatConfig): HeartbeatTiming {
  const tickMs: number = Math.max(MIN_TICK_MS, Math.floor(heartbeatIntervalMs / 3));
  const lostAfterMs: number = sessionTimeoutMs - 2 * tickMs;

  const healthyGapMs: number =
    heartbeatIntervalMs + Math.max(FETCH_MAX_WAIT_MS, tickMs) + 2 * tickMs;

  if (lostAfterMs < healthyGapMs) {
    throw new Error(
      `KAFKA_SESSION_TIMEOUT (${sessionTimeoutMs}) is too short for KAFKA_IDLE_HEARTBEAT_INTERVAL ` +
        `(${heartbeatIntervalMs}): the session must be at least ${healthyGapMs + 2 * tickMs}ms`,
    );
  }

  return { tickMs, lostAfterMs };
}

// kafkajs's error types are not declared with `cause`, though the constructor takes it.
function withCause(cause: unknown): KafkaJSErrorMetadata {
  return { cause } as KafkaJSErrorMetadata;
}

/**
 * No heartbeat answered for nearly a session: the broker evicts this member about now. kafkajs's
 * runner rejoins as a new member on this type, instead of handing the same message back to this
 * replica (it does that for any other error).
 */
export class PartitionLostError extends KafkaJSError {
  override readonly name = 'PartitionLostError';
  readonly type = 'UNKNOWN_MEMBER_ID';

  constructor(message: string, cause?: unknown) {
    super(message, withCause(cause));
  }
}

/**
 * The group rejoined (kafkajs does that on its own, e.g. when a partition leader moves) and gave
 * the partition to another member. kafkajs retries the fetch, now without that partition.
 */
export class PartitionReassignedError extends KafkaJSError {
  override readonly name = 'PartitionReassignedError';
}

// Shutdown. A kafkajs error, so kafkajs does not log it as a failure of eachMessage.
export class ConsumerStoppingError extends KafkaJSError {
  override readonly name = 'ConsumerStoppingError';
}

/**
 * The flow failed on its own. Wrapped because kafkajs treats a TypeError, RangeError,
 * ReferenceError or SyntaxError as unrecoverable and crashes the consumer for good on the first
 * delivery; this way kafkajs retries the message, then restarts the consumer.
 */
export class StationFlowError extends Error {
  override readonly name = 'StationFlowError';

  constructor(cause: unknown) {
    super(`Flow failed: ${cause instanceof Error ? cause.message : String(cause)}`, { cause });
  }
}

/**
 * Step 1 (Take) of the Runner Controller flows. Messages arrive one at a time with autoCommit off.
 *
 * - Malformed: committed, as it can never succeed. Logged and counted by one group only.
 * - Another group's: committed, and nothing else.
 * - Valid: handed to the flow while a heartbeat keeps the group membership alive. The offset is
 *   committed only after the flow resolves, and only while this member still holds the partition.
 * - The flow rejects, or is stopped by shutdown or a lost partition: nothing is committed and an
 *   error is thrown. Returning normally would let kafkajs move past the message, and the next
 *   commit would then cover it without its Job ever being created.
 */
export class StationRequestedHandler {
  private readonly stopping: AbortController = new AbortController();
  private readonly timing: HeartbeatTiming;
  private readonly role: StationConsumerRole;

  constructor(
    private readonly flow: StationFlow,
    private readonly commit: Commit,
    config: StationHandlerConfig,
    private readonly group: GroupMembership,
  ) {
    this.timing = heartbeatTiming(config);
    this.role = config.role;
  }

  // Stops the in-flight flow on shutdown, so the consumer can disconnect without committing it.
  stop(): void {
    this.stopping.abort(new ConsumerStoppingError('consumer is shutting down'));
  }

  // NOTE: undefined for a message this group only commits: malformed, or another group's.
  private ownRequest({
    topic,
    partition,
    message,
  }: EachMessagePayload): StationRequested | undefined {
    const parsed: StationParseResult = parseStationRequested(message.value);

    if (parsed.success) {
      const own: StationRequested | undefined = this.role.takes(parsed.data)
        ? parsed.data
        : undefined;

      return own;
    }

    if (this.role.reportsMalformed) {
      const { reason, detail }: StationParseFailure = parsed;

      messagesMalformedCounter.inc({ reason });
      logger.error(
        { topic, partition, offset: message.offset, reason, detail },
        'Malformed station.requested message; dropping it',
      );
    }

    return undefined;
  }

  async handle(payload: EachMessagePayload): Promise<void> {
    const { topic, partition, message } = payload;
    const log = { topic, partition, offset: message.offset };
    const request: StationRequested | undefined = this.ownRequest(payload);

    if (!request) {
      await this.commit(topic, partition, message.offset);

      return;
    }

    const { run_id: runId, ticket_key: ticket, station, attempt } = request;
    const requestId = `${topic}-${partition}-${message.offset}`;
    const { tickMs, lostAfterMs } = this.timing;
    let lastError: unknown;

    // Why this member may no longer hold the partition, if it may not.
    const membershipProblem = (): Error | undefined => {
      if (!this.group.isAssigned(topic, partition)) {
        return new PartitionReassignedError('The group gave the partition to another member');
      }

      if (this.group.msSinceHeartbeat() >= lostAfterMs) {
        return new PartitionLostError(
          `No heartbeat answered for ${lostAfterMs}ms; the broker is evicting this member`,
          lastError,
        );
      }

      return undefined;
    };

    // Before starting: one heartbeat, then the membership. After a lost partition kafkajs can
    // fetch the same message again before it has rejoined; it must not run under a dead member.
    try {
      await payload.heartbeat();
    } catch (err) {
      if (isRejoinError(err)) {
        logger.warn({ ...log, ticket, err }, 'Partition revoked before the flow started');

        throw err;
      }

      lastError = err;
    }

    const notOwned: Error | undefined = membershipProblem();

    if (notOwned) {
      logger.warn({ ...log, ticket, err: notOwned }, 'Partition not held; not starting the flow');

      throw notOwned;
    }

    const lostPartition: AbortController = new AbortController();
    const signal: AbortSignal = AbortSignal.any([this.stopping.signal, lostPartition.signal]);
    // One heartbeat at a time: a slow broker would otherwise pile up a request every tick.
    let beating: boolean = false;
    const heartbeat: NodeJS.Timeout = setInterval((): void => {
      if (signal.aborted) return;

      // Checked on every tick, not only when a heartbeat fails: a broker that stops answering
      // fails a request only at kafkajs's requestTimeout, which can be past the session timeout.
      const problem: Error | undefined = membershipProblem();

      if (problem) {
        logger.error(
          { ...log, ticket, err: problem },
          'Partition no longer held; stopping the flow',
        );
        lostPartition.abort(problem);

        return;
      }

      if (beating) return;

      beating = true;
      payload
        .heartbeat()
        .then(
          (): void => {
            lastError = undefined;
          },
          (err: unknown): void => {
            if (isRejoinError(err)) {
              logger.warn({ ...log, ticket, err }, 'Partition revoked mid-flow; stopping the flow');
              lostPartition.abort(err);

              return;
            }

            // kafkajs retries on its own; a single missed heartbeat is not fatal. A later tick
            // stops the flow once no heartbeat has been answered for nearly a session.
            lastError = err;
            logger.warn({ ...log, ticket, err }, 'Heartbeat failed while the flow waits');
          },
        )
        .finally((): void => {
          beating = false;
        });
    }, tickMs);

    try {
      await this.flow(request, { requestId, signal });
    } catch (err) {
      if (signal.aborted) {
        logger.info(
          { ...log, ticket, err, reason: signal.reason },
          'Flow stopped before it finished; offset not committed',
        );

        // The abort reason itself, not the AbortError a pending sleep wraps it in: it tells
        // kafkajs what to do (rejoin on a rebalance or a lost partition, nothing on shutdown).
        throw abortReason(signal);
      }

      flowFailuresCounter.inc();
      logger.error({ ...log, ticket, err }, 'Flow failed; offset not committed');

      throw new StationFlowError(err);
    } finally {
      clearInterval(heartbeat);
    }

    // The flow finished, but shutdown or a lost partition came first, or the group has given the
    // partition away since: another member may already own the message, so leave it uncommitted.
    const lateProblem: Error | undefined = signal.aborted
      ? abortReason(signal)
      : this.group.isAssigned(topic, partition)
        ? undefined
        : new PartitionReassignedError('The group gave the partition to another member');

    if (lateProblem) {
      logger.info(
        { ...log, ticket, reason: lateProblem },
        'Flow finished after the partition was lost or the consumer stopped; offset not committed',
      );

      throw lateProblem;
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

/** Builds a `station.requested` consumer: manual commits, one message at a time. */
export function createStationConsumer({
  topic,
  flow,
  heartbeatIntervalMs,
  sessionTimeoutMs,
  role,
}: StationConsumerOptions): StationConsumer {
  // The handler commits and reads the membership through the consumer, created right after it.
  const handler: StationRequestedHandler = new StationRequestedHandler(
    flow,
    (t, p, o) => consumer.commit(t, p, o),
    { heartbeatIntervalMs, sessionTimeoutMs, role },
    {
      msSinceHeartbeat: () => consumer.msSinceHeartbeat(),
      isAssigned: (t, p) => consumer.isAssigned(t, p),
    },
  );
  const consumer: EachMessageConsumer = new EachMessageConsumer({
    name: role.name,
    fromBeginning: role.fromBeginning,
    topics: [topic],
    autoCommit: false,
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
