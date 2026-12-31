import { ControllerRuns, FailedRunReport } from '../../src/integrations/forge-api/forge-api.types';
import { ForgeApiClient, ForgeApiError } from '../../src/integrations/forge-api/forge-api.client';
import { messagesMalformedCounter } from '../../src/runner/runner.metrics';
import { flowFailuresCounter } from '../../src/runner/runner.metrics';
import { StationRequested } from '../../src/runner/station.message';
import { MetricObjectWithValues, MetricValue } from 'prom-client';
import { createStationFlow } from '../../src/runner/station.flow';
import { StationJobResult } from '../../src/runner/runner.types';
import { StationFlow } from '../../src/runner/station.consumer';
import { BudgetCheck } from '../../src/runner/budget-check';
import { TicketCheck } from '../../src/runner/ticket-check';
import { WorkerRun } from '../../src/runner/runner.types';
import { CapacityGate } from '../../src/runner/capacity';
import { RunPoller } from '../../src/runner/run-poller';
import { RunCheck } from '../../src/runner/run-check';
import { Sleep } from '../../src/runner/sleep';
import { randomUUID } from 'crypto';
import { Mock, vi } from 'vitest';

// NOTE: logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const { logger } = vi.hoisted(() => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

vi.mock('../../src/helpers/logger', () => ({ logger }));
// NOTE: the lanes' roles come with the Kafka consumer, which reads its settings on import.
vi.mock('../../src/helpers/env', () => ({ env: {} }));

describe('RunPoller', function () {
  type Metric = MetricObjectWithValues<MetricValue<string>>;

  const TOKEN: string = 'controller-token-secret';
  const RUN_CODE: string = 'a'.repeat(64);
  const INTERVAL_MS: number = 5000;
  const RETRY_INTERVAL_MS: number = 15_000;
  const MALFORMED_LOG: string = 'Malformed run in the answer of forge; skipping it';
  const REPORT_FAILED_LOG: string = 'Could not report a dead run; every poll tries again';
  const REASON: string = 'The agent container ended without reporting: exit code 137';

  let answer: ControllerRuns;
  let runs: Map<string, WorkerRun>;
  let maxWorkers: number;
  let calls: string[];
  let wake: () => void;
  let rounds: number;
  let poller: RunPoller;
  let hold: Mock<Sleep>;
  let listRuns: Mock<() => Promise<WorkerRun[]>>;
  let deleteRunning: Mock<(runId: string) => Promise<string[]>>;
  let createForStation: Mock<(message: StationRequested) => Promise<StationJobResult>>;
  let getControllerRuns: Mock<(ids: string[], token: string) => Promise<ControllerRuns>>;
  let stopStarts: Mock<() => void>;
  let reportRunFailed: Mock<(report: FailedRunReport) => Promise<void>>;
  let getBudget: Mock<() => Promise<{ allowed: boolean }>>;

  function request(overrides: Partial<StationRequested> = {}): StationRequested {
    const message: StationRequested = {
      run_id: randomUUID(),
      ticket_id: randomUUID(),
      ticket_key: 'GM-42',
      station: 'build',
      agent_type: 'code',
      attempt: 1,
      repositories: ['o/r'],
      organization: 'o',
      ...overrides,
    };

    return message;
  }

  // NOTE: a wait that only an abort ends.
  const untilAbort: Sleep = async (_ms, signal) => {
    await new Promise<void>((_resolve, reject) => {
      signal?.addEventListener('abort', () => reject(signal.reason));
    });
  };

  // NOTE: the poller's own sleep: each round ends here, until the test starts the next one.
  const roundSleep: Mock<Sleep> = vi.fn<Sleep>(async (_ms, signal) => {
    await new Promise<void>((resolve, reject) => {
      wake = resolve;
      rounds += 1;
      signal?.addEventListener('abort', () => reject(signal.reason));
    });
  });

  // NOTE: the real flow and checks, so what a polled run passes is what a Kafka message passes.
  function realFlow(): StationFlow {
    const retry: { retryIntervalMs: number } = { retryIntervalMs: RETRY_INTERVAL_MS };
    const forgeApi: Pick<ForgeApiClient, 'getTicket' | 'getRun' | 'getBudget'> = {
      getTicket: async (id: string) => {
        calls.push('ticket');

        return { id, key: 'GM-42', title: 't', status: 'ready', repositories: [] };
      },
      getRun: async (_ticketId: string, id: string) => {
        calls.push('run');

        return { id, status: 'requested' };
      },
      getBudget,
    };

    const countRunning = async (): Promise<number> => {
      calls.push('capacity');

      const { length: count }: WorkerRun[] = [...runs.values()].filter(({ running }) => running);

      return count;
    };

    const clear = async (): Promise<void> => {
      calls.push('older runs');
    };

    const flow: StationFlow = createStationFlow({
      ticketCheck: new TicketCheck(forgeApi, retry),
      budgetCheck: new BudgetCheck(forgeApi),
      capacity: new CapacityGate({ countRunning }, { ...retry, maxWorkers }, hold),
      runCheck: new RunCheck(forgeApi, retry),
      olderJobs: { clear },
      jobCreator: { createForStation },
      jobs: { deleteRunning },
      retryIntervalMs: RETRY_INTERVAL_MS,
      sleepFn: hold,
    });

    return flow;
  }

  async function start(flow: StationFlow = realFlow()): Promise<void> {
    poller = new RunPoller({
      workers: { listRuns, deleteRunning, stopStarts },
      forgeApi: { getControllerRuns, reportRunFailed },
      flow,
      token: TOKEN,
      intervalMs: INTERVAL_MS,
      sleepFn: roundSleep,
    });

    await poller.run();
    await roundEnd(1);
  }

  async function roundEnd(count: number): Promise<void> {
    await vi.waitFor(() => expect(rounds).toBe(count), { interval: 1 });
    // NOTE: lets the flows the round started go as far as they can.
    await new Promise((resolve) => setImmediate(resolve));
  }

  async function nextRound(): Promise<void> {
    const count: number = rounds + 1;

    wake();
    await roundEnd(count);
  }

  function sentIds(): string[][] {
    const ids: string[][] = getControllerRuns.mock.calls.map(([sent]) => sent);

    return ids;
  }

  function created(): string[] {
    const ids: string[] = createForStation.mock.calls.map(([{ run_id: runId }]) => runId);

    return ids;
  }

  function finished(runId: string): WorkerRun {
    const run: WorkerRun = {
      runId,
      running: false,
      failure: { ticketId: randomUUID(), reason: REASON },
    };

    return run;
  }

  function timesLogged(message: string): number {
    const lines: unknown[][] = logger.error.mock.calls;
    const times: number = lines.filter(([, line]) => line === message).length;

    return times;
  }

  beforeEach(function () {
    vi.clearAllMocks();
    messagesMalformedCounter.reset();
    flowFailuresCounter.reset();
    answer = { requested: [], ended: [] };
    runs = new Map();
    maxWorkers = 5;
    calls = [];
    rounds = 0;
    hold = vi.fn(untilAbort);
    listRuns = vi.fn(async () => [...runs.values()]);
    deleteRunning = vi.fn(async (runId) => (runs.delete(runId) ? [runId] : []));
    createForStation = vi.fn(async ({ run_id: runId }) => {
      calls.push('create');
      runs.set(runId, { runId, running: true });

      return { name: runId, created: true };
    });

    getControllerRuns = vi.fn(async () => answer);
    reportRunFailed = vi.fn(async () => {});
    stopStarts = vi.fn();
    getBudget = vi.fn(async () => {
      calls.push('budget');

      return { allowed: true };
    });
  });

  afterEach(async function () {
    await poller.close();
  });

  it('should do nothing on an empty answer', async function () {
    await start();

    expect(getControllerRuns).toHaveBeenCalledExactlyOnceWith(
      [],
      TOKEN,
      expect.any(String),
      expect.any(AbortSignal),
    );

    expect(roundSleep).toHaveBeenCalledExactlyOnceWith(INTERVAL_MS, expect.any(AbortSignal));
    expect(createForStation).not.toHaveBeenCalled();
    expect(deleteRunning).not.toHaveBeenCalled();
    expect(reportRunFailed).not.toHaveBeenCalled();
  });

  it('should pass a waiting run through every check before it is created', async function () {
    const waiting: StationRequested = request();

    answer.requested = [waiting];
    await start();

    expect(calls).toEqual([
      'ticket',
      'run',
      'older runs',
      'budget',
      'capacity',
      'run',
      'older runs',
      'create',
      'run',
    ]);

    expect(createForStation).toHaveBeenCalledExactlyOnceWith(waiting);
  });

  it('should not create a run while there is no room', async function () {
    const busy: string = randomUUID();

    maxWorkers = 1;
    runs.set(busy, { runId: busy, running: true });
    answer.requested = [request()];
    await start();

    expect(createForStation).not.toHaveBeenCalled();
    expect(hold).toHaveBeenCalledExactlyOnceWith(RETRY_INTERVAL_MS, expect.any(AbortSignal));
  });

  describe('when forge lists a run many times', function () {
    it('should start it once', async function () {
      const waiting: StationRequested = request();

      answer.requested = [waiting];
      await start();
      await nextRound();
      await nextRound();

      expect(created()).toEqual([waiting.run_id]);
    });

    it('should not start a finished run again', async function () {
      const waiting: StationRequested = request({ run_id: randomUUID().toUpperCase() });
      const runId: string = waiting.run_id.toLowerCase();

      runs.set(runId, { runId, running: false });
      answer.requested = [waiting];
      await start();

      expect(createForStation).not.toHaveBeenCalled();
    });

    it('should start it once when it finishes starting in the middle of a round', async function () {
      const waiting: StationRequested = request();
      const { run_id: runId }: StationRequested = waiting;
      let finishStart: () => void = () => {};

      const flow: Mock<StationFlow> = vi.fn(async () => {
        await new Promise<void>((resolve) => {
          finishStart = resolve;
        });
      });

      answer.requested = [waiting];
      await start(flow);

      // NOTE: the flow ends after the list was read without the run, and before forge answers.
      getControllerRuns.mockImplementationOnce(async () => {
        runs.set(runId, { runId, running: true });
        finishStart();
        await new Promise((resolve) => setImmediate(resolve));

        return answer;
      });

      await nextRound();
      await nextRound();

      expect(flow).toHaveBeenCalledTimes(1);
    });
  });

  describe('lanes and errors', function () {
    it('should start a plan run while a gateway run waits for budget', async function () {
      const gateway: StationRequested = request();
      const plan: StationRequested = request({ run_code: RUN_CODE });

      getBudget.mockResolvedValue({ allowed: false });
      answer.requested = [gateway, plan];
      await start();

      expect(created()).toEqual([plan.run_id]);
    });

    it('should run one flow at a time in a lane, in the order of forge', async function () {
      const first: StationRequested = request();
      const second: StationRequested = request();

      answer.requested = [first, second];
      await start();

      expect(created()).toEqual([first.run_id]);

      await nextRound();

      expect(created()).toEqual([first.run_id, second.run_id]);
    });

    it('should count and log a malformed run once, and start the others', async function () {
      const good: StationRequested = request();
      const bad: object = { ...request(), organization: undefined, run_code: RUN_CODE };

      answer.requested = [bad, 'no object', good];
      await start();
      await nextRound();

      const { values }: Metric = await messagesMalformedCounter.get();
      const logged: string = JSON.stringify(logger.error.mock.calls);

      expect(values).toEqual([{ labels: { reason: 'schema' }, value: 2 }]);
      expect(timesLogged(MALFORMED_LOG)).toBe(2);
      expect(logged).not.toContain(RUN_CODE);
      expect(created()).toEqual([good.run_id]);
    });

    it('should let the other runs go first after a flow fails', async function () {
      const [a, b, c]: StationRequested[] = [request(), request(), request()];
      const flow: Mock<StationFlow> = vi.fn().mockRejectedValue(new Error('no image'));

      answer.requested = [a, b, c];
      await start(flow);
      for (let round = 0; round < 4; round += 1) await nextRound();

      const tried: string[] = flow.mock.calls.map(([{ run_id: runId }]) => runId);
      const { values }: Metric = await flowFailuresCounter.get();

      expect(tried).toEqual([a, b, c, a, b].map(({ run_id: runId }) => runId));
      expect(values[0].value).toBe(5);
    });

    it.each([
      { label: 'forge is down', fail: () => getControllerRuns },
      { label: 'the backend does not answer', fail: () => listRuns },
    ])('should go on polling when $label', async function ({ fail }) {
      const waiting: StationRequested = request();
      const mock: Mock = fail();

      mock.mockRejectedValueOnce(new ForgeApiError('down'));
      answer.requested = [waiting];
      await start();

      expect(createForStation).not.toHaveBeenCalled();

      await nextRound();

      expect(created()).toEqual([waiting.run_id]);
    });
  });

  describe('sent runs', function () {
    it('should send at most 100, running ones first', async function () {
      const running: string = randomUUID();

      for (let count = 0; count < 100; count += 1) {
        const runId: string = randomUUID();

        runs.set(runId, finished(runId));
      }

      runs.set(running, { runId: running, running: true });
      await start();

      const [sent]: string[][] = sentIds();

      expect(sent).toHaveLength(100);
      expect(sent[0]).toBe(running);
      // NOTE: the one that was left out is not reported either, since forge was not asked about it.
      expect(reportRunFailed).toHaveBeenCalledTimes(99);
    });

    it('should remove only ended runs that were sent', async function () {
      const ended: string = randomUUID();
      const open: string = randomUUID();

      runs.set(ended, { runId: ended, running: true });
      runs.set(open, { runId: open, running: true });
      answer.ended = [ended.toUpperCase(), randomUUID()];
      await start();

      expect(deleteRunning).toHaveBeenCalledExactlyOnceWith(ended);
    });

    it('should try a failed removal again, and remove the others', async function () {
      const [a, b]: string[] = [randomUUID(), randomUUID()];

      runs.set(a, { runId: a, running: true });
      runs.set(b, { runId: b, running: true });
      answer.ended = [a, b];
      deleteRunning.mockRejectedValueOnce(new Error('no answer'));
      await start();
      await nextRound();

      expect(deleteRunning.mock.calls).toEqual([[a], [b], [a]]);
      expect(runs.size).toBe(0);
    });

    it('should not send or remove a closed Kubernetes Job again', async function () {
      const runId: string = randomUUID();

      runs.set(runId, { runId, running: false });
      answer.ended = [runId];
      deleteRunning.mockResolvedValue([]);
      await start();
      await nextRound();

      expect(sentIds()).toEqual([[runId], []]);
      expect(deleteRunning).toHaveBeenCalledTimes(1);
    });

    it('should send a closed run again when it runs', async function () {
      const runId: string = randomUUID();

      runs.set(runId, { runId, running: true });
      answer.ended = [runId];
      deleteRunning.mockResolvedValue([]);
      await start();
      await nextRound();

      expect(sentIds()).toEqual([[runId], [runId]]);
      expect(deleteRunning).toHaveBeenCalledTimes(2);
    });
  });

  describe('dead runs', function () {
    let runId: string;
    let dead: WorkerRun;

    beforeEach(function () {
      runId = randomUUID();
      dead = finished(runId);
      runs.set(runId, dead);
    });

    it('should report one until forge lists it as ended, then remove it', async function () {
      await start();
      await nextRound();

      expect(reportRunFailed).toHaveBeenCalledTimes(2);
      expect(reportRunFailed).toHaveBeenCalledWith(
        { runId, ...dead.failure },
        expect.any(String),
        expect.any(AbortSignal),
      );

      expect(deleteRunning).not.toHaveBeenCalled();

      answer.ended = [runId];
      await nextRound();

      expect(reportRunFailed).toHaveBeenCalledTimes(2);
      expect(deleteRunning).toHaveBeenCalledExactlyOnceWith(runId);
    });

    it('should not report or start again one that forge still lists as waiting', async function () {
      answer.requested = [request({ run_id: runId })];
      await start();

      expect(reportRunFailed).toHaveBeenCalledTimes(1);
      expect(createForStation).not.toHaveBeenCalled();
    });

    it.each([
      { label: 'a running run', run: { running: true } },
      { label: 'a finished Kubernetes run', run: { running: false } },
    ])('should not report $label', async function ({ run }) {
      runs.set(runId, { runId, ...run });
      await start();

      expect(reportRunFailed).not.toHaveBeenCalled();
    });

    it('should not report when forge gives no usable answer', async function () {
      getControllerRuns.mockRejectedValueOnce(new ForgeApiError('bad shape'));
      await start();

      expect(reportRunFailed).not.toHaveBeenCalled();
    });

    it('should try a failed report again, log it once and finish the round', async function () {
      const waiting: StationRequested = request();

      reportRunFailed.mockRejectedValue(new ForgeApiError('down'));
      answer.requested = [waiting];
      await start();
      await nextRound();

      expect(reportRunFailed).toHaveBeenCalledTimes(2);
      expect(timesLogged(REPORT_FAILED_LOG)).toBe(1);
      expect(created()).toEqual([waiting.run_id]);
      expect(deleteRunning).not.toHaveBeenCalled();
    });
  });

  it('should abort a waiting flow on close, wait for it and not count it', async function () {
    getBudget.mockResolvedValue({ allowed: false });
    answer.requested = [request()];
    await start();
    await poller.close();

    const { values }: Metric = await flowFailuresCounter.get();

    expect(hold).toHaveBeenCalledTimes(1);
    expect(createForStation).not.toHaveBeenCalled();
    expect(values[0].value).toBe(0);
    expect(rounds).toBe(1);
  });

  it('should end a start that is still in progress on close, and not count it', async function () {
    const starting: PromiseWithResolvers<StationJobResult> = Promise.withResolvers();

    createForStation.mockReturnValue(starting.promise);
    stopStarts.mockImplementation(() => starting.reject(new Error('stopped')));
    answer.requested = [request()];
    await start();
    await vi.waitFor(() => expect(createForStation).toHaveBeenCalledTimes(1), { interval: 1 });
    await poller.close();

    const { values }: Metric = await flowFailuresCounter.get();

    expect(stopStarts).toHaveBeenCalledTimes(1);
    expect(values[0].value).toBe(0);
  });
});
