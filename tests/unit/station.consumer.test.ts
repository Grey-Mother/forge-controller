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
    kafka: { consumer, producer, consumerConfig: vi.fn() },
  };
});

vi.mock('../../src/helpers/logger', () => ({ logger }));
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
const HEARTBEAT_MS = 1_000;
const valid = { ticket: 'FAC-123', station: 'build', attempt: 1 };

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
      const handler = new StationRequestedHandler(flow, commit, {
        heartbeatIntervalMs: HEARTBEAT_MS,
      });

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
    const handler = new StationRequestedHandler(flow, commit, {
      heartbeatIntervalMs: HEARTBEAT_MS,
    });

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
      {
        heartbeatIntervalMs: HEARTBEAT_MS,
      },
    );

    await expect(handler.handle(payload(valid))).rejects.toBe(err);
    expect(commit).not.toHaveBeenCalled();
    expect(logger.error).toHaveBeenCalledWith(
      expect.objectContaining({ ticket: 'FAC-123', offset: '41', err }),
      'Flow failed; offset not committed',
    );
  });

  it('should rethrow a failed commit', async function () {
    const err = new Error('commit failed');
    const handler = new StationRequestedHandler(
      vi.fn<StationFlow>().mockResolvedValue(undefined),
      vi.fn().mockRejectedValue(err),
      { heartbeatIntervalMs: HEARTBEAT_MS },
    );

    await expect(handler.handle(payload(valid))).rejects.toBe(err);
  });

  it('should heartbeat while the flow waits and stop once it resolves', async function () {
    vi.useFakeTimers();
    const heartbeat = vi.fn().mockResolvedValue(undefined);
    const { flow, control } = pendingFlow();
    const handler = new StationRequestedHandler(flow, vi.fn().mockResolvedValue(undefined), {
      heartbeatIntervalMs: HEARTBEAT_MS,
    });

    const handling = handler.handle(payload(valid, heartbeat));
    await vi.advanceTimersByTimeAsync(HEARTBEAT_MS * 3);
    expect(heartbeat).toHaveBeenCalledTimes(3);

    control.resolve();
    await handling;
    await vi.advanceTimersByTimeAsync(HEARTBEAT_MS * 3);
    expect(heartbeat).toHaveBeenCalledTimes(3);
  });

  it('should keep the flow running when a heartbeat fails for another reason', async function () {
    vi.useFakeTimers();
    const heartbeat = vi.fn().mockRejectedValue(Object.assign(new Error('timeout'), {}));
    const { flow, control } = pendingFlow();
    const handler = new StationRequestedHandler(flow, vi.fn().mockResolvedValue(undefined), {
      heartbeatIntervalMs: HEARTBEAT_MS,
    });

    const handling = handler.handle(payload(valid, heartbeat));
    await vi.advanceTimersByTimeAsync(HEARTBEAT_MS);

    expect(control.signal?.aborted).toBe(false);
    expect(logger.warn).toHaveBeenCalledWith(
      expect.objectContaining({ ticket: 'FAC-123' }),
      'Heartbeat failed while the flow waits',
    );

    control.resolve();
    await handling;
  });

  it('should stop the flow and not commit when a heartbeat says the partition was revoked', async function () {
    vi.useFakeTimers();
    const revoked = Object.assign(new Error('rebalancing'), { type: 'REBALANCE_IN_PROGRESS' });
    const heartbeat = vi.fn().mockRejectedValue(revoked);
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new StationRequestedHandler(flow, commit, {
      heartbeatIntervalMs: HEARTBEAT_MS,
    });

    const handling = handler.handle(payload(valid, heartbeat));
    const outcome = expect(handling).rejects.toBe(revoked);
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());
    control.signal?.addEventListener('abort', () => control.reject(control.signal?.reason));
    await vi.advanceTimersByTimeAsync(HEARTBEAT_MS);

    await outcome;
    expect(commit).not.toHaveBeenCalled();
    expect(logger.info).toHaveBeenCalledWith(
      expect.objectContaining({ ticket: 'FAC-123' }),
      'Flow stopped before it finished; offset not committed',
    );
  });

  it('should stop the in-flight flow on stop() without committing', async function () {
    const commit = vi.fn();
    const { flow, control } = pendingFlow();
    const handler = new StationRequestedHandler(flow, commit, {
      heartbeatIntervalMs: HEARTBEAT_MS,
    });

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
      heartbeatIntervalMs: HEARTBEAT_MS,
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
  });

  it('should log a consumer crash', async function () {
    await createStationConsumer({
      topic: TOPIC,
      flow: vi.fn<StationFlow>(),
      heartbeatIntervalMs: HEARTBEAT_MS,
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
      heartbeatIntervalMs: HEARTBEAT_MS,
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
      heartbeatIntervalMs: HEARTBEAT_MS,
    });

    await consumer.run();
    const { eachMessage } = kafka.consumer.run.mock.calls[0][0] as {
      eachMessage: (payload: EachMessagePayload) => Promise<void>;
    };
    const handling = eachMessage(payload(valid));
    await vi.waitFor(() => expect(flow).toHaveBeenCalled());
    control.signal?.addEventListener('abort', () => control.reject(control.signal?.reason));
    // kafkajs's disconnect waits for the in-flight eachMessage, so the flow must end first.
    kafka.consumer.disconnect.mockImplementation(() => handling.catch(() => undefined));

    await consumer.close();

    expect(control.signal?.aborted).toBe(true);
    await expect(handling).rejects.toThrow('consumer is shutting down');
    expect(kafka.consumer.commitOffsets).not.toHaveBeenCalled();
    expect(kafka.producer.disconnect).toHaveBeenCalled();
    expect(consumer.shutdownPriority).toBeLessThan(5);
  });
});
