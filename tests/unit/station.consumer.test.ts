import { loadJobTemplate, TemplateValues } from '../../src/integrations/k8s/k8s.template';
import { StationConsumerRole, StationConsumer } from '../../src/runner/runner.types';
import { Ticket } from '../../src/integrations/forge-api/forge-api.client';
import { Budget } from '../../src/integrations/forge-api/forge-api.types';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'fs';
import { JobsRepository } from '../../src/integrations/k8s/k8s.jobs';
import { createStationFlow } from '../../src/runner/station.flow';
import { JobCreatorConfig } from '../../src/runner/runner.types';
import { KafkaJSError, type EachMessagePayload } from 'kafkajs';
import * as Consumer from '../../src/runner/station.consumer';
import { MemoryJobs, memoryJobs } from '../utils/memory-jobs';
import { BudgetCheck } from '../../src/runner/budget-check';
import { BatchV1Api, V1Job } from '@kubernetes/client-node';
import { JobCreator } from '../../src/runner/job-creator';
import { CapacityGate } from '../../src/runner/capacity';
import { register } from 'prom-client';
import { randomUUID } from 'crypto';
import { Mock, vi } from 'vitest';
import { inspect } from 'util';
import { join } from 'path';
import { tmpdir } from 'os';

// logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const { logger, kafka } = vi.hoisted(() => {
  const consumer = {
    connect: vi.fn(),
    subscribe: vi.fn(),
    run: vi.fn(),
    commitOffsets: vi.fn(),
    disconnect: vi.fn(),
    on: vi.fn(),
    events: {
      CRASH: 'consumer.crash',
      HEARTBEAT: 'consumer.heartbeat',
      GROUP_JOIN: 'consumer.group_join',
    },
  };
  const producer = { connect: vi.fn(), disconnect: vi.fn() };

  return {
    logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
    kafka: { consumer, producer, consumerConfig: vi.fn(), exit: vi.fn() },
  };
});

vi.mock('../../src/helpers/logger', () => ({ logger }));
vi.mock('../../src/helpers/utils', () => ({ exit: kafka.exit }));
vi.mock('../../src/helpers/env', () => ({
  env: {
    KAFKA_BASE_GROUP_ID: 'forge-controller-test',
    KAFKA_HOST: 'localhost:9092',
    KAFKA_SESSION_TIMEOUT: 30000,
    KAFKA_IDLE_HEARTBEAT_INTERVAL: 10000,
  },
}));
// Only Kafka is faked: the handler's errors extend the real KafkaJSError.
// kafkajs is CommonJS: its error classes are on the default export, not named exports.
vi.mock('kafkajs', async (importOriginal) => ({
  ...(await importOriginal<{ default: typeof import('kafkajs') }>()).default,
  Kafka: class {
    consumer(config: unknown) {
      kafka.consumerConfig(config);

      return kafka.consumer;
    }

    producer() {
      return kafka.producer;
    }
  },
}));

const TOPIC = 'forge.station.requested';
const HEARTBEAT_MS = 9_000;
// The handler ticks at a third of the heartbeat interval; kafkajs throttles to the interval itself.
const TICK_MS = 3_000;
const CONFIG = {
  heartbeatIntervalMs: HEARTBEAT_MS,
  sessionTimeoutMs: 30_000,
  role: Consumer.GATEWAY_ROLE,
};

// The session minus two ticks: the handler stops a flow after this long with no answered heartbeat.
const LOST_AFTER_MS = 24_000;
// A member the broker keeps answering, with the partition assigned.
const healthy: Consumer.GroupMembership = { msSinceHeartbeat: () => 0, isAssigned: () => true };

// A member whose last answered heartbeat was when this was called (fake timers drive Date.now).
function silentSinceNow(): Consumer.GroupMembership {
  const since: number = Date.now();

  return { msSinceHeartbeat: () => Date.now() - since, isAssigned: () => true };
}

// The listener the consumer registered for a kafkajs event.
function listener(event: string): (e: unknown) => void {
  const call = kafka.consumer.on.mock.calls.find(([name]) => name === event);

  if (!call) throw new Error(`no listener for ${event}`);

  return call[1] as (e: unknown) => void;
}

// kafkajs's GROUP_JOIN event, assigning partition 2 of the topic to this member.
function joinGroup(partitions: number[] = [2]): void {
  listener('consumer.group_join')({ payload: { memberAssignment: { [TOPIC]: partitions } } });
}
const valid = {
  run_id: '3f1c2a9e-7b4d-4e0a-9c61-2d8f5b7a1e44',
  ticket_id: '9b2e6c1d-0a3f-4c8b-8e7d-5f4a2b1c9d07',
  ticket_key: 'GM-42',
  station: 'build',
  agent_type: 'code',
  attempt: 1,
  repositories: ['grey-mother/forge', 'grey-mother/agent'],
  organization: 'grey-mother',
};

function payload(value: unknown, heartbeat = vi.fn().mockResolvedValue(undefined)) {
  const raw: Buffer | null =
    value === null ? null : Buffer.from(typeof value === 'string' ? value : JSON.stringify(value));

  return {
    topic: TOPIC,
    partition: 2,
    message: { offset: '41', value: raw, headers: {} },
    heartbeat,
    pause: vi.fn(),
  } as unknown as EachMessagePayload;
}

async function flowFailures(): Promise<number> {
  const metric = await register.getSingleMetric('forge_runner_flow_failures_total')?.get();

  return metric?.values[0]?.value ?? 0;
}

async function malformedCount(reason: string): Promise<number> {
  const metric = await register.getSingleMetric('forge_runner_messages_malformed_total')?.get();

  return metric?.values.find((value) => value.labels.reason === reason)?.value ?? 0;
}

// A flow that stays pending until the test settles it, like a real flow waiting on a check.
function pendingFlow() {
  const control: { resolve: () => void; reject: (err: unknown) => void; signal?: AbortSignal } = {
    resolve: () => undefined,
    reject: () => undefined,
  };
  const flow = vi.fn<Consumer.StationFlow>(
    (_message, { signal }) =>
      new Promise<void>((resolve, reject) => {
        control.resolve = resolve;
        control.reject = reject;
        control.signal = signal;
      }),
  );

  return { flow, control };
}

beforeEach(function () {
  vi.clearAllMocks();
  vi.useRealTimers();
});

describe('StationRequestedHandler', function () {
  it.each([
    ['empty', null],
    ['json', '{not json'],
    ['schema', { ...valid, attempt: 'one' }],
  ])(
    'should log, count and commit a malformed (%s) message without running the flow',
    async function (reason, value) {
      const before = await malformedCount(reason);
      const flow = vi.fn<Consumer.StationFlow>();
      const commit = vi.fn().mockResolvedValue(undefined);
      const handler = new Consumer.StationRequestedHandler(flow, commit, CONFIG, healthy);

      await handler.handle(payload(value));

      expect(flow).not.toHaveBeenCalled();
      expect(commit).toHaveBeenCalledWith(TOPIC, 2, '41');
      expect(await malformedCount(reason)).toBe(before + 1);
      expect(logger.error).toHaveBeenCalledWith(
        expect.objectContaining({ topic: TOPIC, partition: 2, offset: '41', reason }),
        'Malformed station.requested message; dropping it',
      );
    },
  );

  it('should drop a message with a malformed MCP code without logging any of it', async function () {
    const mcpCode: string = 'CD34'.repeat(16);
    const malformed: EachMessagePayload = payload({ ...valid, mcp_code: mcpCode });
    const flow: Mock<Consumer.StationFlow> = vi.fn<Consumer.StationFlow>();
    const commit: Mock<() => Promise<void>> = vi.fn().mockResolvedValue(undefined);
    const handler: Consumer.StationRequestedHandler = new Consumer.StationRequestedHandler(
      flow,
      commit,
      CONFIG,
      healthy,
    );

    await handler.handle(malformed);

    const calls: unknown[] = Object.values(logger).flatMap((log) => log.mock.calls);
    const logged: string = JSON.stringify(calls);

    expect(flow).not.toHaveBeenCalled();
    expect(commit).toHaveBeenCalledExactlyOnceWith(TOPIC, 2, '41');
    expect(logged).toContain('at mcp_code');
    expect(logged).not.toContain(mcpCode);
    expect(logged).not.toContain(valid.run_id);
    expect(logged).not.toContain(valid.ticket_id);
    expect(logged).not.toContain(valid.ticket_key);
    expect(logged).not.toContain(valid.organization);
  });

  it('should hand a valid message to the flow and not commit until it resolves', async function () {
    const { flow, control } = pendingFlow();
    const commit = vi.fn().mockResolvedValue(undefined);
    const handler = new Consumer.StationRequestedHandler(flow, commit, CONFIG, healthy);

    const handling = handler.handle(payload(valid));
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());

    expect(flow).toHaveBeenCalledWith(valid, {
      requestId: `${TOPIC}-2-41`,
      signal: expect.any(AbortSignal),
    });
    expect(commit).not.toHaveBeenCalled();

    control.resolve();
    await handling;
    expect(commit).toHaveBeenCalledExactlyOnceWith(TOPIC, 2, '41');
  });

  it('should not commit, and rethrow, when the flow rejects', async function () {
    const err = new Error('boom');
    const commit = vi.fn();
    const handler = new Consumer.StationRequestedHandler(
      vi.fn<Consumer.StationFlow>().mockRejectedValue(err),
      commit,
      CONFIG,
      healthy,
    );

    const failures = await flowFailures();

    await expect(handler.handle(payload(valid))).rejects.toMatchObject({
      name: 'StationFlowError',
      cause: err,
    });
    expect(commit).not.toHaveBeenCalled();
    expect(await flowFailures()).toBe(failures + 1);
    expect(logger.error).toHaveBeenCalledWith(
      expect.objectContaining({ ticket: 'GM-42', offset: '41', err }),
      'Flow failed; offset not committed',
    );
  });

  it('should rethrow a failed commit', async function () {
    const err = new Error('commit failed');
    const handler = new Consumer.StationRequestedHandler(
      vi.fn<Consumer.StationFlow>().mockResolvedValue(undefined),
      vi.fn().mockRejectedValue(err),
      CONFIG,
      healthy,
    );

    await expect(handler.handle(payload(valid))).rejects.toBe(err);
  });

  it('should heartbeat while the flow waits and stop once it resolves', async function () {
    vi.useFakeTimers();
    const heartbeat = vi.fn().mockResolvedValue(undefined);
    const { flow, control } = pendingFlow();
    const handler = new Consumer.StationRequestedHandler(
      flow,
      vi.fn().mockResolvedValue(undefined),
      CONFIG,
      healthy,
    );

    const handling = handler.handle(payload(valid, heartbeat));
    await vi.advanceTimersByTimeAsync(TICK_MS * 3);
    // One before the flow starts, then one a tick.
    expect(heartbeat).toHaveBeenCalledTimes(4);

    control.resolve();
    await handling;
    await vi.advanceTimersByTimeAsync(TICK_MS * 3);
    expect(heartbeat).toHaveBeenCalledTimes(4);
  });

  it('should keep the flow running when a heartbeat fails for another reason', async function () {
    vi.useFakeTimers();
    const heartbeat = vi.fn().mockRejectedValue(new Error('timeout'));
    const { flow, control } = pendingFlow();
    const handler = new Consumer.StationRequestedHandler(
      flow,
      vi.fn().mockResolvedValue(undefined),
      CONFIG,
      healthy,
    );

    const handling = handler.handle(payload(valid, heartbeat));
    await vi.advanceTimersByTimeAsync(TICK_MS);

    expect(control.signal?.aborted).toBe(false);
    expect(logger.warn).toHaveBeenCalledWith(
      expect.objectContaining({ ticket: 'GM-42' }),
      'Heartbeat failed while the flow waits',
    );

    control.resolve();
    await handling;
  });

  it.each([
    'REBALANCE_IN_PROGRESS',
    'NOT_COORDINATOR_FOR_GROUP',
    'ILLEGAL_GENERATION',
    'UNKNOWN_MEMBER_ID',
  ])('should stop the flow and not commit when a heartbeat fails with %s', async function (type) {
    vi.useFakeTimers();
    const revoked = Object.assign(new Error('rebalancing'), { type });
    const heartbeat = vi.fn().mockResolvedValueOnce(undefined).mockRejectedValue(revoked);
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new Consumer.StationRequestedHandler(flow, commit, CONFIG, healthy);

    const handling = handler.handle(payload(valid, heartbeat));
    const outcome = expect(handling).rejects.toBe(revoked);
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());
    control.signal?.addEventListener('abort', () => control.reject(control.signal?.reason));
    await vi.advanceTimersByTimeAsync(TICK_MS);

    await outcome;
    expect(commit).not.toHaveBeenCalled();
    expect(logger.info).toHaveBeenCalledWith(
      expect.objectContaining({ ticket: 'GM-42' }),
      'Flow stopped before it finished; offset not committed',
    );
  });

  it('should stop the flow, as a lost member, when no heartbeat is answered for nearly a session', async function () {
    vi.useFakeTimers();
    const unreachable = new Error('broker unreachable');
    const heartbeat = vi.fn().mockRejectedValue(unreachable);
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new Consumer.StationRequestedHandler(flow, commit, CONFIG, silentSinceNow());

    const handling = handler.handle(payload(valid, heartbeat));
    // The type kafkajs's runner rejoins on as a new member, instead of redelivering to this one.
    const outcome = expect(handling).rejects.toMatchObject({
      name: 'PartitionLostError',
      type: 'UNKNOWN_MEMBER_ID',
      cause: unreachable,
    });
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());
    control.signal?.addEventListener('abort', () => control.reject(control.signal?.reason));

    await vi.advanceTimersByTimeAsync(LOST_AFTER_MS - TICK_MS);
    expect(control.signal?.aborted).toBe(false);

    await vi.advanceTimersByTimeAsync(TICK_MS);
    await outcome;
    expect(control.signal?.reason).toBeInstanceOf(KafkaJSError);
    expect(commit).not.toHaveBeenCalled();
    expect(logger.error).toHaveBeenCalledWith(
      expect.objectContaining({ ticket: 'GM-42' }),
      'Partition no longer held; stopping the flow',
    );
  });

  it('should stop the flow when a heartbeat hangs for nearly a session', async function () {
    vi.useFakeTimers();
    // The check before the flow is answered; every heartbeat after it hangs.
    const heartbeat = vi
      .fn()
      .mockResolvedValueOnce(undefined)
      .mockImplementation(() => new Promise<void>(() => undefined));
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new Consumer.StationRequestedHandler(flow, commit, CONFIG, silentSinceNow());

    const handling = handler.handle(payload(valid, heartbeat));
    const outcome = expect(handling).rejects.toBeInstanceOf(Consumer.PartitionLostError);
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());
    control.signal?.addEventListener('abort', () => control.reject(control.signal?.reason));

    await vi.advanceTimersByTimeAsync(LOST_AFTER_MS - TICK_MS);
    expect(control.signal?.aborted).toBe(false);

    await vi.advanceTimersByTimeAsync(TICK_MS);
    await outcome;
    expect(heartbeat).toHaveBeenCalledTimes(2);
    expect(commit).not.toHaveBeenCalled();
  });

  it('should send one heartbeat at a time while the broker is slow', async function () {
    vi.useFakeTimers();
    let answer: () => void = () => undefined;
    const heartbeat = vi
      .fn()
      .mockResolvedValueOnce(undefined)
      .mockImplementation(
        () =>
          new Promise<void>((resolve) => {
            answer = resolve;
          }),
      );
    const { flow, control } = pendingFlow();
    const handler = new Consumer.StationRequestedHandler(
      flow,
      vi.fn().mockResolvedValue(undefined),
      CONFIG,
      healthy,
    );

    const handling = handler.handle(payload(valid, heartbeat));
    await vi.advanceTimersByTimeAsync(TICK_MS * 5);
    expect(heartbeat).toHaveBeenCalledTimes(2);

    answer();
    await vi.advanceTimersByTimeAsync(TICK_MS);
    expect(heartbeat).toHaveBeenCalledTimes(3);

    answer();
    control.resolve();
    await handling;
  });

  it('should not commit when the flow resolves after the partition was lost', async function () {
    vi.useFakeTimers();
    const revoked = Object.assign(new Error('rebalancing'), { type: 'REBALANCE_IN_PROGRESS' });
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new Consumer.StationRequestedHandler(flow, commit, CONFIG, healthy);

    const heartbeat = vi.fn().mockResolvedValueOnce(undefined).mockRejectedValue(revoked);
    const handling = handler.handle(payload(valid, heartbeat));
    const outcome = expect(handling).rejects.toBe(revoked);
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());
    await vi.advanceTimersByTimeAsync(TICK_MS);
    expect(control.signal?.aborted).toBe(true);

    // The flow ignores the signal and finishes anyway.
    control.resolve();

    await outcome;
    expect(commit).not.toHaveBeenCalled();
    expect(logger.info).toHaveBeenCalledWith(
      expect.objectContaining({ ticket: 'GM-42' }),
      'Flow finished after the partition was lost or the consumer stopped; offset not committed',
    );
  });

  it('should rethrow the abort reason, not the AbortError a pending sleep wraps it in', async function () {
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new Consumer.StationRequestedHandler(flow, commit, CONFIG, healthy);

    const handling = handler.handle(payload(valid));
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());
    control.signal?.addEventListener('abort', () =>
      control.reject(new DOMException('This operation was aborted', 'AbortError')),
    );

    handler.stop();

    await expect(handling).rejects.toThrow('consumer is shutting down');
    expect(commit).not.toHaveBeenCalled();
  });

  it('should wrap a flow TypeError so kafkajs retries it instead of crashing for good', async function () {
    const typeError = new TypeError("Cannot read properties of undefined (reading 'x')");
    const handler = new Consumer.StationRequestedHandler(
      vi.fn<Consumer.StationFlow>().mockRejectedValue(typeError),
      vi.fn(),
      CONFIG,
      healthy,
    );

    const err = await handler.handle(payload(valid)).catch((e: unknown) => e);

    expect(err).toBeInstanceOf(Consumer.StationFlowError);
    expect(err).not.toBeInstanceOf(TypeError);
    expect((err as Error).cause).toBe(typeError);
  });

  it('should not start the flow when no heartbeat has been answered for nearly a session', async function () {
    const flow = vi.fn<Consumer.StationFlow>();
    const handler = new Consumer.StationRequestedHandler(flow, vi.fn(), CONFIG, {
      msSinceHeartbeat: () => LOST_AFTER_MS,
      isAssigned: () => true,
    });

    await expect(
      handler.handle(payload(valid, vi.fn().mockRejectedValue(new Error('timeout')))),
    ).rejects.toBeInstanceOf(Consumer.PartitionLostError);
    expect(flow).not.toHaveBeenCalled();
  });

  it('should not start the flow when the heartbeat before it reports a rebalance', async function () {
    const flow = vi.fn<Consumer.StationFlow>();
    const revoked = Object.assign(new Error('rebalancing'), { type: 'REBALANCE_IN_PROGRESS' });
    const handler = new Consumer.StationRequestedHandler(flow, vi.fn(), CONFIG, healthy);

    await expect(handler.handle(payload(valid, vi.fn().mockRejectedValue(revoked)))).rejects.toBe(
      revoked,
    );
    expect(flow).not.toHaveBeenCalled();
  });

  it('should stop the flow when a rejoin gives the partition to another member', async function () {
    vi.useFakeTimers();
    let assigned = true;
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new Consumer.StationRequestedHandler(flow, commit, CONFIG, {
      msSinceHeartbeat: () => 0,
      isAssigned: () => assigned,
    });

    const handling = handler.handle(payload(valid));
    const outcome = expect(handling).rejects.toBeInstanceOf(Consumer.PartitionReassignedError);
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());
    control.signal?.addEventListener('abort', () => control.reject(control.signal?.reason));

    assigned = false;
    await vi.advanceTimersByTimeAsync(TICK_MS);

    await outcome;
    expect(commit).not.toHaveBeenCalled();
  });

  it('should stop heartbeating once the flow rejects', async function () {
    vi.useFakeTimers();
    const heartbeat = vi.fn().mockResolvedValue(undefined);
    const { flow, control } = pendingFlow();
    const handler = new Consumer.StationRequestedHandler(flow, vi.fn(), CONFIG, healthy);

    const handling = handler.handle(payload(valid, heartbeat));
    const outcome = expect(handling).rejects.toThrow('boom');
    await vi.advanceTimersByTimeAsync(TICK_MS);
    control.reject(new Error('boom'));
    await outcome;
    const beats: number = heartbeat.mock.calls.length;

    await vi.advanceTimersByTimeAsync(TICK_MS * 3);
    expect(heartbeat).toHaveBeenCalledTimes(beats);
  });

  it('should rethrow a failed commit of a malformed message', async function () {
    const err = new Error('commit failed');
    const handler = new Consumer.StationRequestedHandler(
      vi.fn<Consumer.StationFlow>(),
      vi.fn().mockRejectedValue(err),
      CONFIG,
      healthy,
    );

    await expect(handler.handle(payload('{not json'))).rejects.toBe(err);
  });

  it('should not commit a valid message handled after stop()', async function () {
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new Consumer.StationRequestedHandler(flow, commit, CONFIG, healthy);

    handler.stop();
    const handling = handler.handle(payload(valid));
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());

    expect(control.signal?.aborted).toBe(true);
    control.reject(control.signal?.reason);
    await expect(handling).rejects.toThrow('consumer is shutting down');
    expect(commit).not.toHaveBeenCalled();
  });

  it('should stop the in-flight flow on stop() without committing', async function () {
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new Consumer.StationRequestedHandler(flow, commit, CONFIG, healthy);

    const handling = handler.handle(payload(valid));
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());
    control.signal?.addEventListener('abort', () => control.reject(control.signal?.reason));

    handler.stop();

    await expect(handling).rejects.toThrow('consumer is shutting down');
    expect(commit).not.toHaveBeenCalled();
  });
});

describe('heartbeatTiming', function () {
  it('should accept the defaults', function () {
    expect(
      Consumer.heartbeatTiming({ heartbeatIntervalMs: 10_000, sessionTimeoutMs: 30_000 }),
    ).toEqual({
      tickMs: 3_333,
      lostAfterMs: 23_334,
    });
  });

  it.each([
    [10_000, 12_000],
    [8_000, 10_000],
    [25_000, 30_000],
    [10_000, 25_000],
  ])('should refuse a %ims interval with a %ims session', function (interval, session) {
    expect(() =>
      Consumer.heartbeatTiming({ heartbeatIntervalMs: interval, sessionTimeoutMs: session }),
    ).toThrow('is too short');
  });
});

describe('createStationConsumer', function () {
  it('should subscribe to the configured topic with autoCommit off, one message at a time', async function () {
    const consumer = Consumer.createStationConsumer({
      topic: TOPIC,
      flow: vi.fn<Consumer.StationFlow>(),
      ...CONFIG,
    });

    await consumer.run();

    expect(kafka.consumerConfig).toHaveBeenCalledWith(
      expect.objectContaining({ groupId: 'forge-controller-test.station-requested' }),
    );
    expect(kafka.consumer.subscribe).toHaveBeenCalledWith({
      topics: [TOPIC],
      fromBeginning: false,
    });
    expect(kafka.consumer.run).toHaveBeenCalledWith(
      expect.objectContaining({ autoCommit: false, partitionsConsumedConcurrently: 1 }),
    );
    expect(kafka.consumer.on).toHaveBeenCalledWith('consumer.crash', expect.any(Function));
    expect(kafka.consumerConfig).toHaveBeenCalledWith(
      expect.objectContaining({ maxWaitTimeInMs: 5000 }),
    );
  });

  it.each([
    {
      role: Consumer.GATEWAY_ROLE,
      groupId: 'forge-controller-test.station-requested',
    },
    {
      role: Consumer.PLAN_ROLE,
      groupId: 'forge-controller-test.station-requested-plan',
    },
  ])(
    'should read the topic in the group $groupId, without replaying old requests',
    async function ({ role, groupId }) {
      const group: unknown = expect.objectContaining({ groupId });

      const consumer: StationConsumer = Consumer.createStationConsumer({
        topic: TOPIC,
        flow: vi.fn<Consumer.StationFlow>(),
        ...CONFIG,
        role,
      });

      await consumer.run();

      expect(kafka.consumerConfig).toHaveBeenCalledExactlyOnceWith(group);
      expect(kafka.consumer.subscribe).toHaveBeenCalledExactlyOnceWith({
        topics: [TOPIC],
        fromBeginning: false,
      });
    },
  );

  it('should refuse a session timeout too short for the heartbeat interval', function () {
    expect(() =>
      Consumer.createStationConsumer({
        topic: TOPIC,
        flow: vi.fn<Consumer.StationFlow>(),
        heartbeatIntervalMs: 10_000,
        sessionTimeoutMs: 12_000,
        role: Consumer.GATEWAY_ROLE,
      }),
    ).toThrow('KAFKA_SESSION_TIMEOUT (12000) is too short');
  });

  it('should rethrow the group error under a rejected commit, so kafkajs rejoins', async function () {
    await Consumer.createStationConsumer({
      topic: TOPIC,
      flow: vi.fn<Consumer.StationFlow>(),
      ...CONFIG,
    }).run();
    joinGroup();
    const { eachMessage } = kafka.consumer.run.mock.calls[0][0] as {
      eachMessage: (payload: EachMessagePayload) => Promise<void>;
    };
    const evicted = Object.assign(new Error('unknown member'), { type: 'UNKNOWN_MEMBER_ID' });
    // kafkajs's retrier wraps it in an error its runner does not rejoin on.
    kafka.consumer.commitOffsets.mockRejectedValueOnce(
      new KafkaJSError(new Error('wrapped'), { cause: evicted } as never),
    );

    await expect(eachMessage(payload('{not json'))).rejects.toBe(evicted);
  });

  it('should rethrow other commit errors unchanged', async function () {
    await Consumer.createStationConsumer({
      topic: TOPIC,
      flow: vi.fn<Consumer.StationFlow>(),
      ...CONFIG,
    }).run();
    const { eachMessage } = kafka.consumer.run.mock.calls[0][0] as {
      eachMessage: (payload: EachMessagePayload) => Promise<void>;
    };
    const err = new Error('broker down');
    kafka.consumer.commitOffsets.mockRejectedValueOnce(err);

    await expect(eachMessage(payload('{not json'))).rejects.toBe(err);
  });

  it('should not start the flow when the last join gave the partition to another member', async function () {
    const flow = vi.fn<Consumer.StationFlow>();
    await Consumer.createStationConsumer({ topic: TOPIC, flow, ...CONFIG }).run();
    joinGroup([0, 1]);
    const { eachMessage } = kafka.consumer.run.mock.calls[0][0] as {
      eachMessage: (payload: EachMessagePayload) => Promise<void>;
    };

    await expect(eachMessage(payload(valid))).rejects.toBeInstanceOf(
      Consumer.PartitionReassignedError,
    );
    expect(flow).not.toHaveBeenCalled();
    expect(kafka.consumer.commitOffsets).not.toHaveBeenCalled();
  });

  it.each([
    [false, 1],
    [true, 0],
  ])(
    'should log a consumer crash with restart %s and exit only if kafkajs gives up',
    async function (restart, exits) {
      await Consumer.createStationConsumer({
        topic: TOPIC,
        flow: vi.fn<Consumer.StationFlow>(),
        ...CONFIG,
      }).run();
      const onCrash = listener('consumer.crash');

      const err = new Error('gave up');

      onCrash({ payload: { error: err, restart } });

      expect(logger.error).toHaveBeenCalledWith(
        { err, restart },
        "'station-requested' consumer crashed",
      );
      // No graceful shutdown registered in this test, so it exits at once.
      expect(kafka.exit).toHaveBeenCalledTimes(exits);
      if (exits) expect(kafka.exit).toHaveBeenCalledWith(1);
    },
  );

  it('should commit the next offset once the flow resolves', async function () {
    await Consumer.createStationConsumer({
      topic: TOPIC,
      flow: vi.fn<Consumer.StationFlow>().mockResolvedValue(undefined),
      ...CONFIG,
    }).run();
    joinGroup();
    const { eachMessage } = kafka.consumer.run.mock.calls[0][0] as {
      eachMessage: (payload: EachMessagePayload) => Promise<void>;
    };

    await eachMessage(payload(valid));

    expect(kafka.consumer.commitOffsets).toHaveBeenCalledWith([
      { topic: TOPIC, partition: 2, offset: '42' },
    ]);
  });

  it('should stop the in-flight flow before disconnecting on close', async function () {
    const { flow, control } = pendingFlow();
    const consumer = Consumer.createStationConsumer({
      topic: TOPIC,
      flow,
      ...CONFIG,
    });

    await consumer.run();
    joinGroup();
    const { eachMessage } = kafka.consumer.run.mock.calls[0][0] as {
      eachMessage: (payload: EachMessagePayload) => Promise<void>;
    };
    const handling = eachMessage(payload(valid));
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());
    control.signal?.addEventListener('abort', () => control.reject(control.signal?.reason));
    // kafkajs's disconnect waits for the in-flight eachMessage, so the flow must end first.
    kafka.consumer.disconnect.mockImplementationOnce(() => handling.catch(() => undefined));

    await consumer.close();

    expect(control.signal?.aborted).toBe(true);
    // A kafkajs error, so kafkajs does not log the shutdown as an eachMessage failure.
    await expect(handling).rejects.toBeInstanceOf(Consumer.ConsumerStoppingError);
    expect(kafka.consumer.commitOffsets).not.toHaveBeenCalled();
    expect(kafka.producer.disconnect).toHaveBeenCalled();
    expect(consumer.shutdownPriority).toBeLessThan(5);
  });
});

describe('StationRequestedHandler with the real flow and JobCreator', function () {
  const LABEL_PREFIX: string = 'forge';
  const MAX_WORKERS: number = 2;
  // NOTE: one below max_workers, so the gate admits.
  const ROOM: number = 1;
  const RETRY_INTERVAL_MS: number = 15_000;
  const CREATOR_CONFIG: JobCreatorConfig = {
    ttlSecondsAfterFinished: 3600,
    activeDeadlineSeconds: 3600,
    defaultModel: (): string => 'claude-opus-5-5',
  };

  let jobs: MemoryJobs;
  let crash: Error;
  let commit: Mock<(topic: string, partition: number, offset: string) => Promise<void>>;
  let handler: Consumer.StationRequestedHandler;
  let message: EachMessagePayload;

  // NOTE: the flow as index.ts wires it, with only the ticket lookup and the count stubbed.
  function realFlow(ticket: Ticket): Consumer.StationFlow {
    const countRunning: Mock<() => Promise<number>> = vi.fn().mockResolvedValue(ROOM);
    const waitForTicket: Mock<() => Promise<Ticket>> = vi.fn().mockResolvedValue(ticket);
    const capacity: CapacityGate = new CapacityGate(
      { countRunning },
      { maxWorkers: MAX_WORKERS, retryIntervalMs: RETRY_INTERVAL_MS },
    );

    const jobCreator: JobCreator = new JobCreator(jobs, CREATOR_CONFIG);
    const flow: Consumer.StationFlow = createStationFlow({
      ticketCheck: { waitForTicket },
      capacity,
      runCheck: { isOpen: async (): Promise<boolean> => true },
      olderJobs: { clear: async (): Promise<void> => {} },
      jobCreator,
      jobs,
      retryIntervalMs: RETRY_INTERVAL_MS,
    });

    return flow;
  }

  beforeEach(function () {
    const ticketId: string = randomUUID();
    const ticket: Ticket = {
      id: ticketId,
      key: 'GM-42',
      title: 't',
      status: 'ready',
      repositories: [],
    };

    const value: Record<string, unknown> = { ...valid, run_id: randomUUID(), ticket_id: ticketId };

    jobs = memoryJobs(LABEL_PREFIX);

    const flow: Consumer.StationFlow = realFlow(ticket);

    crash = new Error('pod killed before the commit landed');
    commit = vi.fn().mockRejectedValueOnce(crash).mockResolvedValue(undefined);
    handler = new Consumer.StationRequestedHandler(flow, commit, CONFIG, healthy);
    message = payload(value);
  });

  it('should start one worker and commit the offset once when a crash before commit redelivers it', async function () {
    const first: Promise<void> = handler.handle(message);

    await expect(first).rejects.toBe(crash);

    const redelivered: Promise<void> = handler.handle(message);

    await expect(redelivered).resolves.toBeUndefined();

    const names: string[] = [...jobs.store.keys()];

    expect(names).toHaveLength(1);
    expect(commit.mock.settledResults).toEqual([
      { type: 'rejected', value: crash },
      { type: 'fulfilled', value: undefined },
    ]);

    expect(commit).toHaveBeenNthCalledWith(2, TOPIC, 2, '41');
  });
});

describe('The two consumer groups over one real flow', function () {
  type Commit = (topic: string, partition: number, offset: string) => Promise<void>;

  const LABEL_PREFIX: string = 'forge';
  const MAX_WORKERS: number = 2;
  const RETRY_INTERVAL_MS: number = 15_000;
  const REQUEST_TIMEOUT_MS: number = 10_000;
  const RUN_CODE: string = 'ab12'.repeat(16);
  const MCP_CODE: string = 'cd34'.repeat(16);
  const AGENT_TEMPLATE: string = join(__dirname, '../fixtures/agent-job-template.yaml');
  // NOTE: stands in for an older agent template, as it has no place for a run code.
  const OLDER_TEMPLATE: string = join(__dirname, '../../local/worker-job-template.yaml');
  const CREATOR_CONFIG: JobCreatorConfig = {
    ttlSecondsAfterFinished: 3600,
    activeDeadlineSeconds: 3600,
    defaultModel: (): string => 'claude-opus-5-5',
  };

  let jobs: MemoryJobs;
  let flow: Consumer.StationFlow;
  let gatewayRun: EachMessagePayload;
  let planRun: EachMessagePayload;
  let gatewayCommit: Mock<Commit>;
  let planCommit: Mock<Commit>;
  let gatewayHandler: Consumer.StationRequestedHandler;
  let planHandler: Consumer.StationRequestedHandler;
  let getBudget: Mock<() => Promise<Budget>>;

  function flowOver(target: ConstructorParameters<typeof JobCreator>[0]): Consumer.StationFlow {
    const ticket: Ticket = {
      id: valid.ticket_id,
      key: 'GM-42',
      title: 't',
      status: 'ready',
      repositories: [],
    };

    const countRunning: Mock<() => Promise<number>> = vi.fn().mockResolvedValue(0);
    const waitForTicket: Mock<() => Promise<Ticket>> = vi.fn().mockResolvedValue(ticket);
    const capacity: CapacityGate = new CapacityGate(
      { countRunning },
      { maxWorkers: MAX_WORKERS, retryIntervalMs: RETRY_INTERVAL_MS },
    );

    const budgetCheck: BudgetCheck = new BudgetCheck({ getBudget });
    const jobCreator: JobCreator = new JobCreator(target, CREATOR_CONFIG);
    const stationFlow: Consumer.StationFlow = createStationFlow({
      ticketCheck: { waitForTicket },
      budgetCheck,
      capacity,
      runCheck: { isOpen: async (): Promise<boolean> => true },
      olderJobs: { clear: async (): Promise<void> => {} },
      jobCreator,
      jobs,
      retryIntervalMs: RETRY_INTERVAL_MS,
    });

    return stationFlow;
  }

  function handlerFor(
    role: StationConsumerRole,
    commit: Commit,
    stationFlow: Consumer.StationFlow,
  ): Consumer.StationRequestedHandler {
    const config: typeof CONFIG = { ...CONFIG, role };
    const handler: Consumer.StationRequestedHandler = new Consumer.StationRequestedHandler(
      stationFlow,
      commit,
      config,
      healthy,
    );

    return handler;
  }

  beforeEach(function () {
    const planRunId: string = randomUUID();
    const gatewayRunId: string = randomUUID();

    jobs = memoryJobs(LABEL_PREFIX);
    getBudget = vi.fn().mockResolvedValue({ allowed: false });
    flow = flowOver(jobs);
    gatewayRun = payload({ ...valid, run_id: gatewayRunId });
    planRun = payload({ ...valid, run_id: planRunId, run_code: RUN_CODE });
    gatewayCommit = vi.fn<Commit>().mockResolvedValue(undefined);
    planCommit = vi.fn<Commit>().mockResolvedValue(undefined);
    gatewayHandler = handlerFor(Consumer.GATEWAY_ROLE, gatewayCommit, flow);
    planHandler = handlerFor(Consumer.PLAN_ROLE, planCommit, flow);
  });

  it('should start a plan run at once while a LiteLLM run waits for budget', async function () {
    const waiting: Promise<void> = gatewayHandler.handle(gatewayRun);
    const stopped: Promise<void> = expect(waiting).rejects.toBeInstanceOf(
      Consumer.ConsumerStoppingError,
    );

    await vi.waitFor(() => expect(getBudget).toHaveBeenCalledTimes(1));
    await planHandler.handle(planRun);

    expect(jobs.store.size).toBe(1);
    expect(planCommit).toHaveBeenCalledExactlyOnceWith(TOPIC, 2, '41');
    expect(gatewayCommit).not.toHaveBeenCalled();
    expect(getBudget).toHaveBeenCalledTimes(1);

    gatewayHandler.stop();
    await stopped;
  });

  it('should count and log a malformed message once when both groups read it', async function () {
    const before: number = await malformedCount('json');
    const malformed: EachMessagePayload = payload('{not json');

    await gatewayHandler.handle(malformed);
    await planHandler.handle(malformed);

    const after: number = await malformedCount('json');

    expect(after).toBe(before + 1);
    expect(logger.error).toHaveBeenCalledTimes(1);
    expect(gatewayCommit).toHaveBeenCalledExactlyOnceWith(TOPIC, 2, '41');
    expect(planCommit).toHaveBeenCalledExactlyOnceWith(TOPIC, 2, '41');
  });

  it('should start one worker when both groups get a plan run, and it is delivered again', async function () {
    await gatewayHandler.handle(planRun);

    expect(jobs.create).not.toHaveBeenCalled();
    expect(gatewayCommit).toHaveBeenCalledExactlyOnceWith(TOPIC, 2, '41');

    await planHandler.handle(planRun);
    await gatewayHandler.handle(planRun);
    await planHandler.handle(planRun);

    expect(jobs.store.size).toBe(1);
    expect(jobs.create).toHaveBeenCalledTimes(2);
    expect(planCommit).toHaveBeenCalledTimes(2);
  });

  it('should start a run with only an MCP code in the gateway group, after the budget check', async function () {
    const mcpRunId: string = randomUUID();
    const mcpRun: EachMessagePayload = payload({ ...valid, run_id: mcpRunId, mcp_code: MCP_CODE });

    getBudget.mockResolvedValue({ allowed: true });
    await planHandler.handle(mcpRun);

    expect(planCommit).toHaveBeenCalledExactlyOnceWith(TOPIC, 2, '41');
    expect(getBudget).not.toHaveBeenCalled();
    expect(jobs.create).not.toHaveBeenCalled();

    await gatewayHandler.handle(mcpRun);

    expect(getBudget).toHaveBeenCalledTimes(1);
    expect(jobs.create).toHaveBeenCalledTimes(1);
    expect(gatewayCommit).toHaveBeenCalledExactlyOnceWith(TOPIC, 2, '41');
  });

  it('should commit a LiteLLM run in the plan group without starting it', async function () {
    await planHandler.handle(gatewayRun);

    expect(planCommit).toHaveBeenCalledExactlyOnceWith(TOPIC, 2, '41');
    expect(getBudget).not.toHaveBeenCalled();
    expect(jobs.create).not.toHaveBeenCalled();
  });

  type CreateJob = Mock<(args: { body: V1Job }) => Promise<V1Job>>;

  // NOTE: reads its template again for every Job, as the app does
  function buildRepository(
    createNamespacedJob: CreateJob,
    templatePath: () => string,
  ): JobsRepository {
    const batchApi: BatchV1Api = { createNamespacedJob } as unknown as BatchV1Api;
    const repository: JobsRepository = new JobsRepository(
      batchApi,
      'grey-mother',
      'runner-controller',
      LABEL_PREFIX,
      REQUEST_TIMEOUT_MS,
      (values?: TemplateValues): V1Job => loadJobTemplate(templatePath(), values),
    );

    return repository;
  }

  it.each([{ placeholder: '__RUN_CODE__' }, { placeholder: '__MCP_CODE__' }])(
    'should not log any part of a code when the YAML breaks next to $placeholder',
    async function ({ placeholder }) {
      const root: string = tmpdir();
      const prefix: string = join(root, 'job-template-');
      const directory: string = mkdtempSync(prefix);
      const path: string = join(directory, 'job.yaml');
      const template: string = readFileSync(AGENT_TEMPLATE, 'utf8');
      const broken: string = template.replace(`value: "${placeholder}"`, `value: *${placeholder}`);
      writeFileSync(path, broken);

      const createNamespacedJob: CreateJob = vi.fn(async ({ body }) => body);
      const repository: JobsRepository = buildRepository(createNamespacedJob, () => path);
      const flow: Consumer.StationFlow = flowOver(repository);
      const handler: Consumer.StationRequestedHandler = handlerFor(
        Consumer.PLAN_ROLE,
        planCommit,
        flow,
      );

      const run: EachMessagePayload = payload({ ...valid, run_code: RUN_CODE, mcp_code: MCP_CODE });
      const err: unknown = await handler.handle(run).catch((reason: unknown) => reason);
      const logged: string = inspect([logger.error.mock.calls, err], { depth: null });
      rmSync(directory, { recursive: true });

      expect(err).toMatchObject({
        message: `Flow failed: Cannot read the worker Job template at '${path}'`,
      });
      expect(logged).toContain(`unidentified alias "${placeholder}"`);
      expect(logged).toMatch(/\(\d+:\d+\)/);
      expect(logged).not.toMatch(/(ab12){2}|(cd34){2}/);
      expect(createNamespacedJob).not.toHaveBeenCalled();
    },
  );

  it('should not commit a plan run while the template is an older one, then start it', async function () {
    let templatePath: string = OLDER_TEMPLATE;
    const createNamespacedJob: CreateJob = vi.fn(async ({ body }) => body);
    const repository: JobsRepository = buildRepository(createNamespacedJob, () => templatePath);

    const realFlow: Consumer.StationFlow = flowOver(repository);
    const handler: Consumer.StationRequestedHandler = handlerFor(
      Consumer.PLAN_ROLE,
      planCommit,
      realFlow,
    );

    const refused: Promise<void> = handler.handle(planRun);

    await expect(refused).rejects.toMatchObject({
      name: 'StationFlowError',
      message:
        'Flow failed: The worker Job template has no __RUN_CODE__, so a run on a plan cannot start',
    });

    expect(createNamespacedJob).not.toHaveBeenCalled();
    expect(planCommit).not.toHaveBeenCalled();

    templatePath = AGENT_TEMPLATE;
    await handler.handle(planRun);

    expect(createNamespacedJob).toHaveBeenCalledTimes(1);
    expect(planCommit).toHaveBeenCalledExactlyOnceWith(TOPIC, 2, '41');
  });
});
