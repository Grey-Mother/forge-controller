import {
  createStationConsumer,
  StationFlow,
  StationRequestedHandler,
} from '../../src/runner/station.consumer';
import type { EachMessagePayload } from 'kafkajs';
import { register } from 'prom-client';
import { vi } from 'vitest';

// logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const { logger, kafka } = vi.hoisted(() => {
  const consumer = {
    connect: vi.fn(),
    subscribe: vi.fn(),
    run: vi.fn(),
    commitOffsets: vi.fn(),
    disconnect: vi.fn(),
    on: vi.fn(),
    events: { CRASH: 'consumer.crash' },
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
    KAFKA_SESSION_TIMEOUT: 9000,
    KAFKA_IDLE_HEARTBEAT_INTERVAL: 3000,
  },
}));
vi.mock('kafkajs', () => ({
  logLevel: { INFO: 4 },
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
const HEARTBEAT_MS = 3_000;
// The handler ticks at a third of the heartbeat interval; kafkajs throttles to the interval itself.
const TICK_MS = 1_000;
const CONFIG = { heartbeatIntervalMs: HEARTBEAT_MS, sessionTimeoutMs: 9_000 };
const valid = {
  run_id: '3f1c2a9e-7b4d-4e0a-9c61-2d8f5b7a1e44',
  ticket_id: '9b2e6c1d-0a3f-4c8b-8e7d-5f4a2b1c9d07',
  ticket_key: 'GM-42',
  station: 'build',
  attempt: 1,
  repositories: ['grey-mother/forge', 'grey-mother/agent'],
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
  const flow = vi.fn<StationFlow>(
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
      const flow = vi.fn<StationFlow>();
      const commit = vi.fn().mockResolvedValue(undefined);
      const handler = new StationRequestedHandler(flow, commit, CONFIG);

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

  it('should hand a valid message to the flow and not commit until it resolves', async function () {
    const { flow, control } = pendingFlow();
    const commit = vi.fn().mockResolvedValue(undefined);
    const handler = new StationRequestedHandler(flow, commit, CONFIG);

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
    const handler = new StationRequestedHandler(
      vi.fn<StationFlow>().mockRejectedValue(err),
      commit,
      CONFIG,
    );

    await expect(handler.handle(payload(valid))).rejects.toBe(err);
    expect(commit).not.toHaveBeenCalled();
    expect(logger.error).toHaveBeenCalledWith(
      expect.objectContaining({ ticket: 'GM-42', offset: '41', err }),
      'Flow failed; offset not committed',
    );
  });

  it('should rethrow a failed commit', async function () {
    const err = new Error('commit failed');
    const handler = new StationRequestedHandler(
      vi.fn<StationFlow>().mockResolvedValue(undefined),
      vi.fn().mockRejectedValue(err),
      CONFIG,
    );

    await expect(handler.handle(payload(valid))).rejects.toBe(err);
  });

  it('should heartbeat while the flow waits and stop once it resolves', async function () {
    vi.useFakeTimers();
    const heartbeat = vi.fn().mockResolvedValue(undefined);
    const { flow, control } = pendingFlow();
    const handler = new StationRequestedHandler(flow, vi.fn().mockResolvedValue(undefined), CONFIG);

    const handling = handler.handle(payload(valid, heartbeat));
    await vi.advanceTimersByTimeAsync(TICK_MS * 3);
    expect(heartbeat).toHaveBeenCalledTimes(3);

    control.resolve();
    await handling;
    await vi.advanceTimersByTimeAsync(TICK_MS * 3);
    expect(heartbeat).toHaveBeenCalledTimes(3);
  });

  it('should keep the flow running when a heartbeat fails for another reason', async function () {
    vi.useFakeTimers();
    const heartbeat = vi.fn().mockRejectedValue(Object.assign(new Error('timeout'), {}));
    const { flow, control } = pendingFlow();
    const handler = new StationRequestedHandler(flow, vi.fn().mockResolvedValue(undefined), CONFIG);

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
    const heartbeat = vi.fn().mockRejectedValue(revoked);
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new StationRequestedHandler(flow, commit, CONFIG);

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

  it('should stop the flow once heartbeats have failed for a whole session', async function () {
    vi.useFakeTimers();
    const heartbeat = vi.fn().mockRejectedValue(new Error('broker unreachable'));
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new StationRequestedHandler(flow, commit, CONFIG);

    const handling = handler.handle(payload(valid, heartbeat));
    const outcome = expect(handling).rejects.toThrow('broker unreachable');
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());
    control.signal?.addEventListener('abort', () => control.reject(control.signal?.reason));

    // One heartbeat interval early: a throttled heartbeat() resolves without reaching the broker.
    const lostAfterMs: number = CONFIG.sessionTimeoutMs - HEARTBEAT_MS;
    await vi.advanceTimersByTimeAsync(lostAfterMs - TICK_MS);
    expect(control.signal?.aborted).toBe(false);

    await vi.advanceTimersByTimeAsync(TICK_MS);
    await outcome;
    expect(commit).not.toHaveBeenCalled();
    expect(logger.error).toHaveBeenCalledWith(
      expect.objectContaining({ ticket: 'GM-42' }),
      'No heartbeat for nearly a session; stopping the flow',
    );
  });

  it('should stop the flow when a heartbeat hangs for nearly a session', async function () {
    vi.useFakeTimers();
    const heartbeat = vi.fn(() => new Promise<void>(() => undefined));
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new StationRequestedHandler(flow, commit, CONFIG);

    const handling = handler.handle(payload(valid, heartbeat));
    const outcome = expect(handling).rejects.toThrow('partition lost');
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());
    control.signal?.addEventListener('abort', () => control.reject(control.signal?.reason));

    const lostAfterMs: number = CONFIG.sessionTimeoutMs - HEARTBEAT_MS;
    await vi.advanceTimersByTimeAsync(lostAfterMs - TICK_MS);
    expect(control.signal?.aborted).toBe(false);

    await vi.advanceTimersByTimeAsync(TICK_MS);
    await outcome;
    expect(heartbeat).toHaveBeenCalledTimes(1);
    expect(commit).not.toHaveBeenCalled();
  });

  it('should send one heartbeat at a time while the broker is slow', async function () {
    vi.useFakeTimers();
    let answer: () => void = () => undefined;
    const heartbeat = vi.fn(
      () =>
        new Promise<void>((resolve) => {
          answer = resolve;
        }),
    );
    const { flow, control } = pendingFlow();
    const handler = new StationRequestedHandler(flow, vi.fn().mockResolvedValue(undefined), CONFIG);

    const handling = handler.handle(payload(valid, heartbeat));
    await vi.advanceTimersByTimeAsync(TICK_MS * 5);
    expect(heartbeat).toHaveBeenCalledTimes(1);

    answer();
    await vi.advanceTimersByTimeAsync(TICK_MS);
    expect(heartbeat).toHaveBeenCalledTimes(2);

    answer();
    control.resolve();
    await handling;
  });

  it('should not commit when the flow resolves after the partition was lost', async function () {
    vi.useFakeTimers();
    const revoked = Object.assign(new Error('rebalancing'), { type: 'REBALANCE_IN_PROGRESS' });
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new StationRequestedHandler(flow, commit, CONFIG);

    const handling = handler.handle(payload(valid, vi.fn().mockRejectedValue(revoked)));
    const outcome = expect(handling).rejects.toBe(revoked);
    await vi.advanceTimersByTimeAsync(TICK_MS);
    expect(control.signal?.aborted).toBe(true);

    // The flow ignores the signal and finishes anyway.
    control.resolve();

    await outcome;
    expect(commit).not.toHaveBeenCalled();
    expect(logger.info).toHaveBeenCalledWith(
      expect.objectContaining({ ticket: 'GM-42' }),
      'Flow finished after it was stopped; offset not committed',
    );
  });

  it('should rethrow the abort reason, not the AbortError a pending sleep wraps it in', async function () {
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new StationRequestedHandler(flow, commit, CONFIG);

    const handling = handler.handle(payload(valid));
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());
    control.signal?.addEventListener('abort', () =>
      control.reject(new DOMException('This operation was aborted', 'AbortError')),
    );

    handler.stop();

    await expect(handling).rejects.toThrow('consumer is shutting down');
    expect(commit).not.toHaveBeenCalled();
  });

  it('should stop heartbeating once the flow rejects', async function () {
    vi.useFakeTimers();
    const heartbeat = vi.fn().mockResolvedValue(undefined);
    const { flow, control } = pendingFlow();
    const handler = new StationRequestedHandler(flow, vi.fn(), CONFIG);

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
    const handler = new StationRequestedHandler(
      vi.fn<StationFlow>(),
      vi.fn().mockRejectedValue(err),
      CONFIG,
    );

    await expect(handler.handle(payload('{not json'))).rejects.toBe(err);
  });

  it('should not commit a valid message handled after stop()', async function () {
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new StationRequestedHandler(flow, commit, CONFIG);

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
    const handler = new StationRequestedHandler(flow, commit, CONFIG);

    const handling = handler.handle(payload(valid));
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());
    control.signal?.addEventListener('abort', () => control.reject(control.signal?.reason));

    handler.stop();

    await expect(handling).rejects.toThrow('consumer is shutting down');
    expect(commit).not.toHaveBeenCalled();
  });
});

describe('createStationConsumer', function () {
  it('should subscribe to the configured topic with autoCommit off, one message at a time', async function () {
    const consumer = createStationConsumer({
      topic: TOPIC,
      flow: vi.fn<StationFlow>(),
      ...CONFIG,
    });

    await consumer.run();

    expect(kafka.consumerConfig).toHaveBeenCalledWith(
      expect.objectContaining({ groupId: 'forge-controller-test.station-requested' }),
    );
    expect(kafka.consumer.subscribe).toHaveBeenCalledWith({
      topics: [TOPIC],
      fromBeginning: true,
    });
    expect(kafka.consumer.run).toHaveBeenCalledWith(
      expect.objectContaining({ autoCommit: false, partitionsConsumedConcurrently: 1 }),
    );
    expect(kafka.consumer.on).toHaveBeenCalledWith('consumer.crash', expect.any(Function));
  });

  it.each([
    [false, 1],
    [true, 0],
  ])(
    'should log a consumer crash with restart %s and exit only if kafkajs gives up',
    async function (restart, exits) {
      await createStationConsumer({ topic: TOPIC, flow: vi.fn<StationFlow>(), ...CONFIG }).run();
      const onCrash = kafka.consumer.on.mock.calls[0][1] as (event: unknown) => void;

      onCrash({ payload: { error: new Error('gave up'), restart } });

      expect(kafka.exit).toHaveBeenCalledTimes(exits);
      if (exits) expect(kafka.exit).toHaveBeenCalledWith(1);
    },
  );

  it('should log a consumer crash', async function () {
    await createStationConsumer({
      topic: TOPIC,
      flow: vi.fn<StationFlow>(),
      ...CONFIG,
    }).run();
    const onCrash = kafka.consumer.on.mock.calls[0][1] as (event: unknown) => void;
    const err = new Error('gave up');

    onCrash({ payload: { error: err, restart: false } });

    expect(logger.error).toHaveBeenCalledWith(
      { err, restart: false },
      "'station-requested' consumer crashed",
    );
  });

  it('should commit the next offset once the flow resolves', async function () {
    await createStationConsumer({
      topic: TOPIC,
      flow: vi.fn<StationFlow>().mockResolvedValue(undefined),
      ...CONFIG,
    }).run();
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
    const consumer = createStationConsumer({
      topic: TOPIC,
      flow,
      ...CONFIG,
    });

    await consumer.run();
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
    await expect(handling).rejects.toThrow('consumer is shutting down');
    expect(kafka.consumer.commitOffsets).not.toHaveBeenCalled();
    expect(kafka.producer.disconnect).toHaveBeenCalled();
    expect(consumer.shutdownPriority).toBeLessThan(5);
  });
});
