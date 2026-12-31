import { StationConsumerRole, StationConsumer, StopCommand } from '../../src/runner/runner.types';
import { CommandHandler, createCommandConsumer } from '../../src/runner/command.consumer';
import { StationRequestedHandler, StationFlow } from '../../src/runner/station.consumer';
import { ApiException, BatchV1Api, V1Job, V1JobList } from '@kubernetes/client-node';
import { JobsRepository } from '../../src/integrations/k8s/k8s.jobs';
import { commandsCounter } from '../../src/runner/runner.metrics';
import { labelKeys } from '../../src/integrations/k8s/k8s.labels';
import { GATEWAY_ROLE } from '../../src/runner/station.consumer';
import { CommandError } from '../../src/runner/command.consumer';
import { ConsumerRunConfig, EachMessagePayload } from 'kafkajs';
import { CapacityGate } from '../../src/runner/capacity';
import { randomUUID } from 'crypto';
import { Mock, vi } from 'vitest';

// NOTE: logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const {
  logger,
  kafka,
}: {
  logger: Record<'info' | 'warn' | 'error' | 'debug', Mock>;
  kafka: {
    consumer: { events: object } & Record<
      'connect' | 'subscribe' | 'run' | 'commitOffsets' | 'disconnect' | 'on',
      Mock
    >;
    producer: Record<'connect' | 'disconnect', Mock>;
    consumerConfig: Mock;
  };
} = vi.hoisted(() => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
  kafka: {
    consumer: {
      connect: vi.fn(),
      subscribe: vi.fn(),
      run: vi.fn(),
      commitOffsets: vi.fn(),
      disconnect: vi.fn(),
      on: vi.fn(),
      events: { CRASH: 'crash', HEARTBEAT: 'heartbeat', GROUP_JOIN: 'group_join' },
    },
    producer: { connect: vi.fn(), disconnect: vi.fn() },
    consumerConfig: vi.fn(),
  },
}));

vi.mock('../../src/helpers/logger', () => ({ logger }));
vi.mock('../../src/helpers/utils', () => ({ exit: vi.fn() }));
vi.mock('../../src/helpers/env', () => ({
  env: {
    KAFKA_BASE_GROUP_ID: 'forge-controller-test',
    KAFKA_HOST: 'localhost:9092',
    KAFKA_SESSION_TIMEOUT: 30_000,
    KAFKA_IDLE_HEARTBEAT_INTERVAL: 10_000,
  },
}));

// NOTE: only the Kafka client is faked; kafkajs is CommonJS, so its errors are on the default export.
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

describe('Station commands', function () {
  const TOPIC: string = 'forge.station.commands';
  const PARTITION: number = 2;
  const OFFSET: string = '41';
  const LOG: object = { topic: TOPIC, partition: PARTITION, offset: OFFSET };
  const PREFIX: string = 'forge';
  const MANAGED_BY: string = 'runner-controller';
  const TIMEOUT_MS: number = 10_000;
  const COMPLETE: V1Job['status'] = { conditions: [{ type: 'Complete', status: 'True' }] };
  const Labels: ReturnType<typeof labelKeys> = labelKeys(PREFIX);

  type Commit = (topic: string, partition: number, offset: string) => Promise<void>;
  type Named = { name: string };
  type Selected = { labelSelector?: string };

  let command: StopCommand;
  let stop: EachMessagePayload;
  let fields: object;
  let cluster: Map<string, V1Job>;
  let list: Mock<(request: Selected) => Promise<V1JobList>>;
  let remove: Mock<(request: Named) => Promise<unknown>>;
  let commit: Mock<Commit>;
  let jobs: JobsRepository;
  let handler: CommandHandler;

  function payload(value: unknown): EachMessagePayload {
    const json: string = JSON.stringify(value);
    const message: object = { offset: OFFSET, value: Buffer.from(json), headers: {} };
    const given: unknown = {
      topic: TOPIC,
      partition: PARTITION,
      message,
      heartbeat: vi.fn(),
      pause: vi.fn(),
    };

    return given as EachMessagePayload;
  }

  function addJob(name: string, labels: Record<string, string>, status?: V1Job['status']): void {
    cluster.set(name, { metadata: { name, labels }, status });
  }

  function runLabels(): Record<string, string> {
    const labels: Record<string, string> = {
      [Labels.MANAGED_BY]: MANAGED_BY,
      [Labels.RUN_ID]: command.run_id,
    };

    return labels;
  }

  function matches({ metadata }: V1Job, selector: string): boolean {
    const matched: boolean = selector.split(',').every((term: string): boolean => {
      const [key, value]: string[] = term.split('=');
      const equal: boolean = metadata?.labels?.[key] === value;

      return equal;
    });

    return matched;
  }

  async function counts(): Promise<Record<string, number>> {
    const { values }: Awaited<ReturnType<typeof commandsCounter.get>> = await commandsCounter.get();
    const byPair: Record<string, number> = Object.fromEntries(
      values.map(({ labels, value }) => [`${labels.type}/${labels.result}`, value]),
    );

    return byPair;
  }

  // NOTE: the whole counter, so a second count or one under other labels fails too.
  async function expectCounted(before: Record<string, number>, pair?: string): Promise<void> {
    const after: Record<string, number> = await counts();
    const expected: Record<string, number> = {
      ...before,
      ...(pair && { [pair]: before[pair] + 1 }),
    };

    expect(after).toEqual(expected);
  }

  beforeEach(function () {
    vi.clearAllMocks();
    command = {
      run_id: randomUUID(),
      ticket_id: randomUUID(),
      ticket_key: 'GM-42',
      station: 'build',
      attempt: 1,
      reason: 'stopped',
    };

    stop = payload({ type: 'stop', ...command });
    fields = {
      ...LOG,
      runId: command.run_id,
      ticketId: command.ticket_id,
      ticket: 'GM-42',
      station: 'build',
      attempt: 1,
      reason: 'stopped',
    };

    cluster = new Map();
    list = vi.fn(async ({ labelSelector = '' }: Selected): Promise<V1JobList> => {
      const items: V1Job[] = [...cluster.values()].filter((job) => matches(job, labelSelector));

      return { items };
    });

    remove = vi.fn(async ({ name }: Named): Promise<unknown> => cluster.delete(name));
    commit = vi.fn<Commit>().mockResolvedValue(undefined);

    const api: unknown = { listNamespacedJob: list, deleteNamespacedJob: remove };

    jobs = new JobsRepository(
      api as BatchV1Api,
      'grey-mother',
      MANAGED_BY,
      PREFIX,
      TIMEOUT_MS,
      (): V1Job => ({}),
    );

    handler = new CommandHandler(jobs, commit);
  });

  afterEach(function () {
    vi.useRealTimers();
  });

  describe('CommandHandler', function () {
    it('should export every valid pair of labels from the start', async function () {
      const exported: Record<string, number> = await counts();
      const pairs: string[] = Object.keys(exported);

      expect(pairs.sort()).toEqual([
        'stop/deleted',
        'stop/malformed',
        'stop/not_found',
        'unknown/malformed',
        'unknown/unknown_type',
      ]);
    });

    it('should commit a stop only after its running Job is deleted', async function () {
      const before: Record<string, number> = await counts();
      let finishDelete: (value: unknown) => void = () => undefined;

      addJob('worker', runLabels());
      remove.mockReturnValue(
        new Promise((resolve): void => {
          finishDelete = resolve;
        }),
      );

      const handling: Promise<void> = handler.handle(stop);

      await vi.waitFor(() => expect(remove).toHaveBeenCalledTimes(1));
      expect(commit).not.toHaveBeenCalled();
      finishDelete({});
      await handling;

      expect(commit).toHaveBeenCalledExactlyOnceWith(TOPIC, PARTITION, OFFSET);
      expect(logger.info).toHaveBeenCalledExactlyOnceWith(
        { ...fields, jobs: ['worker'] },
        'Stop command: worker Job deleted',
      );

      await expectCounted(before, 'stop/deleted');
    });

    it('should count one stop once when it deletes two Jobs', async function () {
      const before: Record<string, number> = await counts();

      addJob('worker-1', runLabels());
      addJob('worker-2', runLabels());
      await handler.handle(stop);

      expect(cluster.size).toBe(0);
      await expectCounted(before, 'stop/deleted');
    });

    it.each([
      { label: 'no Job', add: (): void => undefined },
      {
        label: 'only a finished Job',
        add: (): void => addJob('worker', runLabels(), COMPLETE),
      },
    ])('should commit a stop as not_found when the run has $label', async function ({ add }) {
      const before: Record<string, number> = await counts();

      add();
      await handler.handle(stop);

      expect(remove).not.toHaveBeenCalled();
      expect(commit).toHaveBeenCalledExactlyOnceWith(TOPIC, PARTITION, OFFSET);
      expect(logger.info).toHaveBeenCalledExactlyOnceWith(
        fields,
        'Stop command: the run has no running worker Job',
      );

      await expectCounted(before, 'stop/not_found');
    });

    it.each([
      { label: 'without the managed-by label', missing: Labels.MANAGED_BY },
      { label: 'without the run-id label', missing: Labels.RUN_ID },
    ])('should leave a Job $label alone', async function ({ missing }) {
      const { [missing]: _dropped, ...labels }: Record<string, string> = runLabels();

      addJob('other', labels);
      addJob('worker', runLabels());
      await handler.handle(stop);

      expect([...cluster.keys()]).toEqual(['other']);
    });

    it("should leave another run's Job alone", async function () {
      const otherRun: string = randomUUID();

      addJob('other', { ...runLabels(), [Labels.RUN_ID]: otherRun });
      await handler.handle(stop);

      expect([...cluster.keys()]).toEqual(['other']);
    });

    it.each([
      {
        label: 'a stop without a run id',
        value: { type: 'stop' },
        type: 'stop',
        detail: '✖ Invalid input: expected string, received undefined\n  → at run_id',
      },
      {
        label: 'a message without a type',
        value: {},
        type: 'unknown',
        detail: '✖ Invalid input: expected string, received undefined\n  → at type',
      },
    ])('should log, count and commit $label', async function ({ value, type, detail }) {
      const before: Record<string, number> = await counts();
      const malformed: EachMessagePayload = payload(value);

      await handler.handle(malformed);

      expect(list).not.toHaveBeenCalled();
      expect(commit).toHaveBeenCalledExactlyOnceWith(TOPIC, PARTITION, OFFSET);
      expect(logger.error).toHaveBeenCalledExactlyOnceWith(
        { ...LOG, type, reason: 'schema', detail },
        'Malformed station command; dropping it',
      );

      await expectCounted(before, `${type}/malformed`);
    });

    it('should log, count and commit an unknown type', async function () {
      const before: Record<string, number> = await counts();
      const unknown: EachMessagePayload = payload({ ...command, type: 'pause' });

      await handler.handle(unknown);

      expect(list).not.toHaveBeenCalled();
      expect(commit).toHaveBeenCalledExactlyOnceWith(TOPIC, PARTITION, OFFSET);
      expect(logger.warn).toHaveBeenCalledExactlyOnceWith(
        { ...LOG, type: 'pause' },
        'Unknown station command; skipping it',
      );

      await expectCounted(before, 'unknown/unknown_type');
    });

    it.each([
      {
        label: 'the list fails',
        error: new ApiException(500, 'list failed', '', {}),
        fail: (error: Error): unknown => list.mockRejectedValue(error),
      },
      {
        label: 'the delete fails',
        error: new ApiException(500, 'delete failed', '', {}),
        fail: (error: Error): unknown => remove.mockRejectedValue(error),
      },
      {
        // NOTE: kafkajs crashes for good on a raw TypeError.
        label: 'the client throws a TypeError',
        error: new TypeError('fetch failed'),
        fail: (error: Error): unknown => list.mockRejectedValue(error),
      },
    ])('should reject, commit nothing and count nothing when $label', async function (given) {
      const { error, fail }: { error: Error; fail: (error: Error) => unknown } = given;
      const before: Record<string, number> = await counts();

      addJob('worker', runLabels());
      fail(error);

      const handling: Promise<void> = handler.handle(stop);

      await expect(handling).rejects.toBeInstanceOf(CommandError);
      await expect(handling).rejects.toMatchObject({
        message: `Command failed: ${error.message}`,
        cause: error,
      });

      expect(commit).not.toHaveBeenCalled();
      expect(logger.error).toHaveBeenCalledExactlyOnceWith(
        { ...fields, err: error },
        'Stop command failed; offset not committed',
      );

      await expectCounted(before);
    });

    it('should reject and commit nothing when Kubernetes does not answer', async function () {
      const never: Promise<V1JobList> = new Promise(() => undefined);

      vi.useFakeTimers();
      list.mockReturnValue(never);

      const handling: Promise<void> = handler.handle(stop);
      const rejected: Promise<void> = expect(handling).rejects.toMatchObject({
        name: 'CommandError',
        message: `Command failed: No answer within ${TIMEOUT_MS}ms`,
      });

      await vi.advanceTimersByTimeAsync(TIMEOUT_MS);
      await rejected;
      expect(commit).not.toHaveBeenCalled();
    });

    it('should end as not_found when a failed commit redelivers the stop', async function () {
      const error: Error = new Error('commit failed');

      addJob('worker', runLabels());
      commit.mockRejectedValueOnce(error);

      await expect(handler.handle(stop)).rejects.toBe(error);

      const before: Record<string, number> = await counts();

      await handler.handle(stop);

      expect(remove).toHaveBeenCalledTimes(1);
      expect(commit).toHaveBeenCalledTimes(2);
      await expectCounted(before, 'stop/not_found');
    });

    it('should delete and commit while a station request waits for a worker slot', async function () {
      const role: StationConsumerRole = GATEWAY_ROLE;
      const stationCommit: Mock<Commit> = vi.fn<Commit>().mockResolvedValue(undefined);
      const capacity: CapacityGate = new CapacityGate(jobs, {
        maxWorkers: 1,
        retryIntervalMs: 60_000,
      });

      const flow: StationFlow = async (_message, { signal }): Promise<void> => {
        await capacity.waitForCapacity({ signal });
      };

      const station: StationRequestedHandler = new StationRequestedHandler(
        flow,
        stationCommit,
        { heartbeatIntervalMs: 9_000, sessionTimeoutMs: 30_000, role },
        { msSinceHeartbeat: () => 0, isAssigned: () => true },
      );

      const request: object = {
        run_id: randomUUID(),
        ticket_id: randomUUID(),
        ticket_key: 'GM-43',
        station: 'build',
        agent_type: 'code',
        attempt: 1,
        repositories: ['grey-mother/forge'],
        organization: 'grey-mother',
      };

      addJob('worker', runLabels());

      const requested: EachMessagePayload = payload(request);
      const waiting: Promise<void> = station.handle(requested);
      const stopped: Promise<void> = expect(waiting).rejects.toThrow('consumer is shutting down');

      await vi.waitFor(() => expect(list).toHaveBeenCalledTimes(1));
      await handler.handle(stop);

      expect(cluster.size).toBe(0);
      expect(commit).toHaveBeenCalledExactlyOnceWith(TOPIC, PARTITION, OFFSET);
      expect(stationCommit).not.toHaveBeenCalled();
      station.stop();
      await stopped;
    });
  });

  describe('createCommandConsumer', function () {
    let consumer: StationConsumer;

    // NOTE: hands a message to the callback the consumer gave kafkajs.
    async function deliver(value: unknown): Promise<void> {
      const config: ConsumerRunConfig = kafka.consumer.run.mock.calls[0][0];
      const delivered: EachMessagePayload = payload(value);

      await config.eachMessage!(delivered);
    }

    beforeEach(function () {
      kafka.consumer.commitOffsets.mockResolvedValue(undefined);
      consumer = createCommandConsumer({ topic: TOPIC, jobs });
    });

    it('should read the topic from its beginning, in its own group with autoCommit off', async function () {
      await consumer.run();

      expect(kafka.consumerConfig).toHaveBeenCalledExactlyOnceWith(
        expect.objectContaining({ groupId: 'forge-controller-test.station-commands' }),
      );

      expect(kafka.consumer.subscribe).toHaveBeenCalledExactlyOnceWith({
        topics: [TOPIC],
        fromBeginning: true,
      });

      expect(kafka.consumer.run).toHaveBeenCalledExactlyOnceWith({
        autoCommit: false,
        partitionsConsumedConcurrently: 1,
        eachMessage: expect.any(Function),
      });
    });

    it('should commit the next offset of a handled stop', async function () {
      await consumer.run();
      await deliver({ type: 'stop', ...command });

      expect(kafka.consumer.commitOffsets).toHaveBeenCalledExactlyOnceWith([
        { topic: TOPIC, partition: PARTITION, offset: '42' },
      ]);
    });

    it('should rethrow the group error under a rejected commit, so kafkajs rejoins', async function () {
      const rebalance: Error = Object.assign(new Error('rebalance'), {
        type: 'REBALANCE_IN_PROGRESS',
      });

      const wrapped: Error = new Error('retries exceeded', { cause: rebalance });

      kafka.consumer.commitOffsets.mockRejectedValue(wrapped);
      await consumer.run();

      await expect(deliver({ type: 'stop', ...command })).rejects.toBe(rebalance);
    });

    it('should disconnect on close, before the Kubernetes client', async function () {
      await consumer.close();

      expect(consumer.shutdownPriority).toBe(1);
      expect(kafka.consumer.disconnect).toHaveBeenCalledTimes(1);
    });
  });
});
