import { ForgeApiError } from '../../src/integrations/forge-api/forge-api.client';
import { FlowContext, StationFlow } from '../../src/runner/station.consumer';
import { Ticket } from '../../src/integrations/forge-api/forge-api.client';
import { Budget } from '../../src/integrations/forge-api/forge-api.types';
import { Run } from '../../src/integrations/forge-api/forge-api.types';
import { StationRequested } from '../../src/runner/station.message';
import { StationJobRequest } from '../../src/runner/runner.types';
import { createStationFlow } from '../../src/runner/station.flow';
import { JobCreatorConfig } from '../../src/runner/runner.types';
import { StationJobResult } from '../../src/runner/runner.types';
import { MemoryJobs, memoryJobs } from '../utils/memory-jobs';
import { BudgetCheck } from '../../src/runner/budget-check';
import { RunRequest } from '../../src/runner/runner.types';
import { JobCreator } from '../../src/runner/job-creator';
import { ConflictError } from '../../src/helpers/errors';
import { CapacityGate } from '../../src/runner/capacity';
import { RunCheck } from '../../src/runner/run-check';
import { jobName } from '../../src/runner/job-name';
import { V1Job } from '@kubernetes/client-node';
import { Sleep } from '../../src/runner/sleep';
import { waiting } from '../utils/metrics';
import { randomUUID } from 'crypto';
import { Mock, vi } from 'vitest';

// NOTE: logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const { logger } = vi.hoisted(() => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

vi.mock('../../src/helpers/logger', () => ({ logger }));

describe('createStationFlow', function () {
  const MAX_WORKERS: number = 2;
  // NOTE: one below max_workers, so the gate admits.
  const ROOM: number = 1;
  const RETRY_INTERVAL_MS: number = 15_000;
  const REQUEST_ID: string = 'forge.station.requested-0-42';
  const CREATED_LOG: string = 'Worker Job exists';

  let runId: string;
  let ticketId: string;
  let message: StationRequested;
  let ticket: Ticket;
  let controller: AbortController;
  let ctx: FlowContext;
  let waitForTicket: Mock<() => Promise<Ticket | undefined>>;
  let countRunning: Mock<() => Promise<number>>;
  let sleep: Mock<(ms: number, signal?: AbortSignal) => Promise<void>>;
  let createForStation: Mock<(message: StationRequested) => Promise<StationJobResult>>;
  let isOpen: Mock<(request: RunRequest, signal: AbortSignal) => Promise<boolean>>;
  let deleteRunning: Mock<(runId: string) => Promise<string[]>>;
  let flow: StationFlow;

  // NOTE: a real gate over the stubbed count; sleepFn omitted means the production sleep.
  function gatedFlow(sleepFn?: Sleep): StationFlow {
    const capacity: CapacityGate = new CapacityGate(
      { countRunning },
      { maxWorkers: MAX_WORKERS, retryIntervalMs: RETRY_INTERVAL_MS },
      sleepFn,
    );

    const gated: StationFlow = createStationFlow({
      ticketCheck: { waitForTicket },
      capacity,
      runCheck: { isOpen },
      jobCreator: { createForStation },
      jobs: { deleteRunning },
      retryIntervalMs: RETRY_INTERVAL_MS,
    });

    return gated;
  }

  beforeEach(function () {
    vi.clearAllMocks();
    runId = randomUUID();
    ticketId = randomUUID();
    message = {
      run_id: runId,
      ticket_id: ticketId,
      ticket_key: 'GM-42',
      station: 'build',
      agent_type: 'code',
      attempt: 1,
      repositories: ['grey-mother/forge', 'grey-mother/agent'],
      organization: 'grey-mother',
    };

    ticket = { id: ticketId, key: 'GM-42', title: 't', status: 'ready', repositories: [] };
    controller = new AbortController();
    ctx = { requestId: REQUEST_ID, signal: controller.signal };
    waitForTicket = vi.fn().mockResolvedValue(ticket);
    countRunning = vi.fn().mockResolvedValue(ROOM);
    sleep = vi.fn().mockResolvedValue(undefined);
    createForStation = vi.fn().mockResolvedValue({ name: 'gm-42-build-1', created: true });
    isOpen = vi.fn().mockResolvedValue(true);
    deleteRunning = vi.fn().mockResolvedValue([]);
    flow = gatedFlow(sleep);
  });

  afterEach(function () {
    vi.useRealTimers();
  });

  it('should resolve with no count and no Job when the ticket is not found', async function () {
    waitForTicket.mockResolvedValue(undefined);

    const result: Promise<void> = flow(message, ctx);

    await expect(result).resolves.toBeUndefined();
    expect(waitForTicket).toHaveBeenCalledWith(
      { ticketId, requestId: REQUEST_ID },
      { signal: controller.signal },
    );

    expect(countRunning).not.toHaveBeenCalled();
    expect(createForStation).not.toHaveBeenCalled();
  });

  it('should create the Job at once when there is room, then resolve', async function () {
    const result: Promise<void> = flow(message, ctx);

    await expect(result).resolves.toBeUndefined();
    expect(countRunning).toHaveBeenCalledTimes(1);
    expect(sleep).not.toHaveBeenCalled();
    expect(createForStation).toHaveBeenCalledExactlyOnceWith(message);
    expect(logger.info).toHaveBeenCalledWith(
      {
        job: 'gm-42-build-1',
        created: true,
        runId,
        ticketId,
        ticket: 'GM-42',
        station: 'build',
        attempt: 1,
        requestId: REQUEST_ID,
      },
      CREATED_LOG,
    );
  });

  it('should sleep retry_interval while max_workers Jobs run, then create', async function () {
    countRunning
      .mockResolvedValueOnce(MAX_WORKERS)
      .mockResolvedValueOnce(MAX_WORKERS)
      .mockResolvedValueOnce(ROOM);

    const result: Promise<void> = flow(message, ctx);

    await expect(result).resolves.toBeUndefined();
    expect(countRunning).toHaveBeenCalledTimes(3);
    expect(sleep.mock.calls).toEqual([
      [RETRY_INTERVAL_MS, controller.signal],
      [RETRY_INTERVAL_MS, controller.signal],
    ]);

    expect(createForStation).toHaveBeenCalledTimes(1);
  });

  it('should wait as if full when the count fails, then create', async function () {
    const error: Error = new Error('Kubernetes API unavailable');

    countRunning.mockRejectedValueOnce(error);

    const result: Promise<void> = flow(message, ctx);

    await expect(result).resolves.toBeUndefined();
    expect(countRunning).toHaveBeenCalledTimes(2);
    expect(sleep).toHaveBeenCalledExactlyOnceWith(RETRY_INTERVAL_MS, controller.signal);
    expect(createForStation).toHaveBeenCalledTimes(1);
  });

  it('should stop waiting for room and create nothing when the signal fires', async function () {
    const reason: Error = new Error('rebalance');
    // NOTE: the production sleep, so the wait rejects as it does in production.
    const waiting: StationFlow = gatedFlow();

    vi.useFakeTimers();
    countRunning.mockResolvedValue(MAX_WORKERS);

    const result: Promise<void> = waiting(message, ctx);

    await vi.advanceTimersByTimeAsync(0);
    expect(countRunning).toHaveBeenCalledTimes(1);
    controller.abort(reason);

    await expect(result).rejects.toMatchObject({
      name: 'AbortError',
      message: 'The operation was aborted',
      cause: reason,
    });

    expect(createForStation).not.toHaveBeenCalled();
  });

  it('should reject with the abort reason and create nothing when the signal fires as room is found', async function () {
    const reason: Error = new Error('shutdown');

    countRunning.mockImplementation(async (): Promise<number> => {
      controller.abort(reason);

      return ROOM;
    });

    const result: Promise<void> = flow(message, ctx);

    await expect(result).rejects.toBe(reason);
    expect(createForStation).not.toHaveBeenCalled();
  });

  it('should reject with the abort reason when the signal fired before the ticket was found', async function () {
    const reason: Error = new Error('rebalance');

    waitForTicket.mockImplementation(async (): Promise<Ticket> => {
      controller.abort(reason);

      return ticket;
    });

    const result: Promise<void> = flow(message, ctx);

    await expect(result).rejects.toBe(reason);
    expect(countRunning).not.toHaveBeenCalled();
  });

  it('should reject when the ticket check rejects', async function () {
    const error: Error = new Error('aborted');

    waitForTicket.mockRejectedValue(error);

    const result: Promise<void> = flow(message, ctx);

    await expect(result).rejects.toBe(error);
    expect(createForStation).not.toHaveBeenCalled();
  });

  describe('with the budget check', function () {
    const NOT_ALLOWED: Budget = { allowed: false };
    const ALLOWED: Budget = { allowed: true };
    const NO_ANSWER: ForgeApiError = new ForgeApiError(
      'forge-api did not answer the budget lookup',
    );

    let getBudget: Mock<(requestId: string, signal?: AbortSignal) => Promise<Budget>>;

    // NOTE: a real BudgetCheck and gate over the stubbed lookups, as wired with the flag on.
    function budgetFlow(): StationFlow {
      const capacity: CapacityGate = new CapacityGate(
        { countRunning },
        { maxWorkers: MAX_WORKERS, retryIntervalMs: RETRY_INTERVAL_MS },
        sleep,
      );

      const budgetCheck: BudgetCheck = new BudgetCheck({ getBudget });
      const budgeted: StationFlow = createStationFlow({
        ticketCheck: { waitForTicket },
        budgetCheck,
        capacity,
        runCheck: { isOpen },
        jobCreator: { createForStation },
        jobs: { deleteRunning },
        retryIntervalMs: RETRY_INTERVAL_MS,
        sleepFn: sleep,
      });

      return budgeted;
    }

    beforeEach(function () {
      getBudget = vi.fn().mockResolvedValue(ALLOWED);
      flow = budgetFlow();
    });

    it('should create the Job when the budget allows', async function () {
      const result: Promise<void> = flow(message, ctx);

      await expect(result).resolves.toBeUndefined();
      expect(waitForTicket).toHaveBeenCalledTimes(1);
      expect(getBudget).toHaveBeenCalledExactlyOnceWith(REQUEST_ID, controller.signal);
      expect(sleep).not.toHaveBeenCalled();
      expect(createForStation).toHaveBeenCalledExactlyOnceWith(message);
    });

    it.each([
      { label: 'does not allow', answer: async (): Promise<Budget> => NOT_ALLOWED },
      {
        label: 'gives no answer',
        answer: async (): Promise<Budget> => {
          throw NO_ANSWER;
        },
      },
    ])(
      'should sleep retry_interval and check the ticket again when the budget $label',
      async function ({ answer }) {
        getBudget.mockImplementationOnce(answer);

        const result: Promise<void> = flow(message, ctx);

        await expect(result).resolves.toBeUndefined();
        expect(sleep).toHaveBeenCalledExactlyOnceWith(RETRY_INTERVAL_MS, controller.signal);
        expect(waitForTicket).toHaveBeenCalledTimes(2);
        expect(getBudget).toHaveBeenCalledTimes(2);

        const [slept]: number[] = sleep.mock.invocationCallOrder;
        const [, rechecked]: number[] = waitForTicket.mock.invocationCallOrder;

        expect(rechecked).toBeGreaterThan(slept);
        expect(countRunning).toHaveBeenCalledTimes(1);
        expect(createForStation).toHaveBeenCalledExactlyOnceWith(message);
      },
    );

    it('should resolve with no count and no Job when the ticket is gone on the re-check', async function () {
      getBudget.mockResolvedValue(NOT_ALLOWED);
      waitForTicket.mockResolvedValueOnce(ticket).mockResolvedValueOnce(undefined);

      const result: Promise<void> = flow(message, ctx);

      await expect(result).resolves.toBeUndefined();
      expect(getBudget).toHaveBeenCalledTimes(1);
      expect(sleep).toHaveBeenCalledTimes(1);
      expect(countRunning).not.toHaveBeenCalled();
      expect(createForStation).not.toHaveBeenCalled();
    });

    it('should delete the Jobs of a run that ends while it waits for the budget', async function () {
      getBudget.mockResolvedValueOnce(NOT_ALLOWED);
      isOpen.mockResolvedValueOnce(true).mockResolvedValue(false);

      const result: Promise<void> = flow(message, ctx);

      await expect(result).resolves.toBeUndefined();
      expect(sleep).toHaveBeenCalledTimes(1);
      expect(deleteRunning).toHaveBeenCalledExactlyOnceWith(runId);
      expect(countRunning).not.toHaveBeenCalled();
      expect(createForStation).not.toHaveBeenCalled();
    });

    it.each([
      {
        label: 'rejects, as the production sleep does',
        ticketChecks: 1,
        abortDuring: async (reason: Error): Promise<void> => {
          controller.abort(reason);

          throw reason;
        },
      },
      {
        label: 'resolves as the signal fires',
        ticketChecks: 2,
        abortDuring: async (reason: Error): Promise<void> => {
          controller.abort(reason);
        },
      },
    ])(
      'should reject with the abort reason and create nothing when the budget sleep $label',
      async function ({ ticketChecks, abortDuring }) {
        const reason: Error = new Error('rebalance');
        const before: number = await waiting('budget');

        getBudget.mockResolvedValue(NOT_ALLOWED);
        sleep.mockImplementation(async (): Promise<void> => {
          await abortDuring(reason);
        });

        // NOTE: as TicketCheck does, the ticket check throws once the signal has fired.
        waitForTicket.mockImplementation(async (): Promise<Ticket> => {
          controller.signal.throwIfAborted();

          return ticket;
        });

        const result: Promise<void> = flow(message, ctx);

        await expect(result).rejects.toBe(reason);
        expect(waitForTicket).toHaveBeenCalledTimes(ticketChecks);
        expect(getBudget).toHaveBeenCalledTimes(1);
        expect(countRunning).not.toHaveBeenCalled();
        expect(createForStation).not.toHaveBeenCalled();

        const after: number = await waiting('budget');

        expect(after).toBe(before);
      },
    );

    it('should count the request as waiting on the budget only while it sleeps', async function () {
      const before: number = await waiting('budget');
      const during: number[] = [];

      getBudget.mockResolvedValueOnce(NOT_ALLOWED).mockResolvedValueOnce(NOT_ALLOWED);
      sleep.mockImplementation(async (): Promise<void> => {
        const sleeping: number = await waiting('budget');

        during.push(sleeping);
      });

      waitForTicket.mockImplementation(async (): Promise<Ticket> => {
        const checking: number = await waiting('budget');

        during.push(checking);

        return ticket;
      });

      const result: Promise<void> = flow(message, ctx);

      await expect(result).resolves.toBeUndefined();
      expect(during).toEqual([before, before + 1, before, before + 1, before]);

      const after: number = await waiting('budget');

      expect(after).toBe(before);
    });

    it('should create the Job of a plan run without asking for the budget, when it is used up', async function () {
      const planRun: StationRequested = { ...message, run_code: 'ab12'.repeat(16) };

      getBudget.mockResolvedValueOnce(NOT_ALLOWED);

      const result: Promise<void> = flow(planRun, ctx);

      await expect(result).resolves.toBeUndefined();
      expect(getBudget).not.toHaveBeenCalled();
      expect(waitForTicket).toHaveBeenCalledTimes(1);
      expect(countRunning).toHaveBeenCalledTimes(1);
      expect(createForStation).toHaveBeenCalledExactlyOnceWith(planRun);

      const logged: string = JSON.stringify(logger.info.mock.calls);

      expect(logged).toContain(runId);
      expect(logged).not.toContain(planRun.run_code);
    });

    it('should ask for the budget of a run with only an MCP code, and not log the code', async function () {
      const mcpRun: StationRequested = { ...message, mcp_code: 'cd34'.repeat(16) };
      const result: Promise<void> = flow(mcpRun, ctx);

      await expect(result).resolves.toBeUndefined();
      expect(getBudget).toHaveBeenCalledTimes(1);
      expect(createForStation).toHaveBeenCalledExactlyOnceWith(mcpRun);

      const logged: string = JSON.stringify(logger.info.mock.calls);

      expect(logged).toContain(runId);
      expect(logged).not.toContain(mcpRun.mcp_code);
    });

    it('should skip the budget check when it is off, as before', async function () {
      const off: StationFlow = gatedFlow(sleep);
      const result: Promise<void> = off(message, ctx);

      await expect(result).resolves.toBeUndefined();
      expect(getBudget).not.toHaveBeenCalled();
      expect(waitForTicket).toHaveBeenCalledTimes(1);
      expect(sleep).not.toHaveBeenCalled();
      expect(createForStation).toHaveBeenCalledExactlyOnceWith(message);
    });
  });

  describe('with the real JobCreator over in-memory Jobs', function () {
    const LABEL_PREFIX: string = 'forge';
    const CREATOR_CONFIG: JobCreatorConfig = {
      ttlSecondsAfterFinished: 3600,
      activeDeadlineSeconds: 3600,
      defaultModel: (): string => 'claude-opus-5-5',
    };

    // NOTE: a fresh creator and gate per call, as after a pod restart.
    function restartedFlow(jobs: MemoryJobs): StationFlow {
      const capacity: CapacityGate = new CapacityGate(
        { countRunning },
        { maxWorkers: MAX_WORKERS, retryIntervalMs: RETRY_INTERVAL_MS },
        sleep,
      );

      const jobCreator: JobCreator = new JobCreator(jobs, CREATOR_CONFIG);
      const restarted: StationFlow = createStationFlow({
        ticketCheck: { waitForTicket },
        capacity,
        runCheck: { isOpen },
        jobCreator,
        jobs,
        retryIntervalMs: RETRY_INTERVAL_MS,
      });

      return restarted;
    }

    let jobs: MemoryJobs;
    let name: string;

    beforeEach(function () {
      const request: StationJobRequest = { runId, ticket: 'GM-42', station: 'build', attempt: 1 };

      jobs = memoryJobs(LABEL_PREFIX);
      name = jobName(request);
    });

    it('should start one worker when a crash before commit redelivers the message', async function () {
      const redelivery: StationRequested = { ...message };
      const first: Promise<void> = restartedFlow(jobs)(message, ctx);

      await expect(first).resolves.toBeUndefined();

      const second: Promise<void> = restartedFlow(jobs)(redelivery, ctx);

      await expect(second).resolves.toBeUndefined();

      const names: string[] = [...jobs.store.keys()];

      expect(names).toEqual([name]);
      const createdLog: object = expect.objectContaining({ job: name, created: true, runId });
      const existingLog: object = expect.objectContaining({ job: name, created: false, runId });

      expect(jobs.create).toHaveBeenCalledTimes(2);
      expect(logger.info).toHaveBeenCalledWith(createdLog, CREATED_LOG);
      expect(logger.info).toHaveBeenCalledWith(existingLog, CREATED_LOG);
    });

    it('should start one worker when two flows take the same message at once', async function () {
      const duplicate: StationRequested = { ...message };
      const first: Promise<void> = restartedFlow(jobs)(message, ctx);
      const second: Promise<void> = restartedFlow(jobs)(duplicate, ctx);
      const both: Promise<void[]> = Promise.all([first, second]);

      await expect(both).resolves.toEqual([undefined, undefined]);

      const names: string[] = [...jobs.store.keys()];

      expect(names).toEqual([name]);
      expect(jobs.create).toHaveBeenCalledTimes(2);
    });

    it('should reject when Kubernetes rejects the Job', async function () {
      const error: Error = new Error('Kubernetes rejected worker Job');

      jobs.create.mockRejectedValue(error);

      const result: Promise<void> = restartedFlow(jobs)(message, ctx);

      await expect(result).rejects.toBe(error);
    });

    it('should reject when the existing Job is gone', async function () {
      const conflict: ConflictError = new ConflictError(`Job '${name}' already exists`);

      jobs.create.mockRejectedValue(conflict);

      const result: Promise<void> = restartedFlow(jobs)(message, ctx);

      await expect(result).rejects.toMatchObject({
        message: `Job '${name}' is gone or being deleted; retry the run`,
      });

      await expect(result).rejects.toBeInstanceOf(ConflictError);
    });

    it('should reject when the existing Job belongs to another run', async function () {
      const otherRunId: string = randomUUID();

      jobs.store.set(name, { metadata: { name, labels: { 'forge/run-id': otherRunId } } });

      const result: Promise<void> = restartedFlow(jobs)(message, ctx);

      await expect(result).rejects.toMatchObject({
        message: `Job '${name}' belongs to run '${otherRunId}', not '${runId}'`,
      });

      await expect(result).rejects.toBeInstanceOf(ConflictError);
      expect(jobs.store.size).toBe(1);
    });
  });

  describe('with the real RunCheck and JobCreator', function () {
    const ENDED_LOG: string = 'Run has ended; no worker Job is left running';
    const NO_ANSWER: ForgeApiError = new ForgeApiError(
      'forge-api did not answer the ticket lookup',
    );

    let jobs: MemoryJobs;
    let name: string;
    let running: Run;
    let failed: Run;
    let getRun: Mock<() => Promise<Run | undefined>>;
    let checked: StationFlow;

    // NOTE: as after a pod restart; only the Jobs and forge-api's answers are kept.
    function restartedFlow(sleepFn?: Sleep): StationFlow {
      const capacity: CapacityGate = new CapacityGate(
        { countRunning },
        { maxWorkers: MAX_WORKERS, retryIntervalMs: RETRY_INTERVAL_MS },
        sleep,
      );

      const jobCreator: JobCreator = new JobCreator(jobs, {
        ttlSecondsAfterFinished: 3600,
        activeDeadlineSeconds: 3600,
        defaultModel: (): string => 'claude-opus-5-5',
      });

      const runCheck: RunCheck = new RunCheck(
        { getRun },
        { retryIntervalMs: RETRY_INTERVAL_MS },
        sleepFn,
      );

      const restarted: StationFlow = createStationFlow({
        ticketCheck: { waitForTicket },
        capacity,
        runCheck,
        jobCreator,
        jobs,
        retryIntervalMs: RETRY_INTERVAL_MS,
      });

      return restarted;
    }

    beforeEach(function () {
      jobs = memoryJobs('forge');
      name = jobName({ runId, ticket: 'GM-42', station: 'build', attempt: 1 });
      running = { id: runId, status: 'running' };
      failed = { id: runId, status: 'failed' };
      getRun = vi.fn().mockResolvedValue(running);
      checked = restartedFlow(sleep);
    });

    it('should check the run before and after the capacity wait, and again after the create', async function () {
      await checked(message, ctx);

      const [firstCheck, secondCheck, lastCheck]: number[] = getRun.mock.invocationCallOrder;
      const order: number[] = [
        waitForTicket.mock.invocationCallOrder[0],
        firstCheck,
        countRunning.mock.invocationCallOrder[0],
        secondCheck,
        jobs.create.mock.invocationCallOrder[0],
        lastCheck,
      ];

      expect(order).toEqual([...order].sort((a, b) => a - b));
      expect(getRun).toHaveBeenCalledTimes(3);
      expect(getRun).toHaveBeenCalledWith(ticketId, runId, REQUEST_ID, controller.signal);
      expect(jobs.deleteRunning).not.toHaveBeenCalled();
      expect([...jobs.store.keys()]).toEqual([name]);
    });

    it('should create no Job when the run ends during the capacity wait', async function () {
      countRunning.mockResolvedValueOnce(MAX_WORKERS);
      sleep.mockImplementation(async (): Promise<void> => {
        getRun.mockResolvedValue(failed);
      });

      await expect(checked(message, ctx)).resolves.toBeUndefined();
      expect(getRun).toHaveBeenCalledTimes(2);
      expect(jobs.create).not.toHaveBeenCalled();
      expect(logger.info).toHaveBeenCalledWith(
        { ticketId, runId, requestId: REQUEST_ID, jobs: [] },
        ENDED_LOG,
      );
    });

    it('should delete the new Job when the run ends between the second check and the create', async function () {
      getRun
        .mockResolvedValueOnce(running)
        .mockResolvedValueOnce(running)
        .mockResolvedValueOnce(failed);

      await expect(checked(message, ctx)).resolves.toBeUndefined();
      expect(jobs.create).toHaveBeenCalledTimes(1);
      expect(jobs.store.size).toBe(0);
      expect(logger.info).toHaveBeenCalledWith(
        { ticketId, runId, requestId: REQUEST_ID, jobs: [name] },
        ENDED_LOG,
      );
    });

    it.each([
      { label: 'first', answered: 0 },
      { label: 'second', answered: 1 },
      { label: 'last', answered: 2 },
    ])(
      'should ask again when forge-api fails at the $label check, and keep one Job',
      async function ({ answered }) {
        for (let i: number = 0; i < answered; i += 1) getRun.mockResolvedValueOnce(running);

        getRun.mockRejectedValueOnce(NO_ANSWER);

        await expect(checked(message, ctx)).resolves.toBeUndefined();
        expect(sleep).toHaveBeenCalledExactlyOnceWith(RETRY_INTERVAL_MS, controller.signal);
        expect(getRun).toHaveBeenCalledTimes(4);
        expect(jobs.create).toHaveBeenCalledTimes(1);
        expect([...jobs.store.keys()]).toEqual([name]);
      },
    );

    it('should reject when the delete fails, and clean up on the redelivery', async function () {
      const error: Error = new Error('Kubernetes API unavailable');

      getRun
        .mockResolvedValueOnce(running)
        .mockResolvedValueOnce(running)
        .mockResolvedValue(failed);

      jobs.deleteRunning.mockRejectedValueOnce(error);

      await expect(checked(message, ctx)).rejects.toBe(error);
      expect([...jobs.store.keys()]).toEqual([name]);

      await expect(restartedFlow(sleep)(message, ctx)).resolves.toBeUndefined();
      expect(jobs.store.size).toBe(0);
      expect(jobs.create).toHaveBeenCalledTimes(1);
    });

    it('should delete the leftover Job when a restart comes before the last check', async function () {
      const reason: Error = new Error('shutdown');

      // NOTE: the shutdown lands during the create, so the Job exists and the last check never asks.
      jobs.create.mockImplementationOnce(async (job: V1Job): Promise<V1Job> => {
        jobs.store.set(name, job);
        controller.abort(reason);

        return job;
      });

      await expect(checked(message, ctx)).rejects.toBe(reason);
      expect([...jobs.store.keys()]).toEqual([name]);

      const redelivery: FlowContext = { ...ctx, signal: new AbortController().signal };

      getRun.mockResolvedValue(failed);

      await expect(restartedFlow(sleep)(message, redelivery)).resolves.toBeUndefined();
      expect(jobs.store.size).toBe(0);
      expect(jobs.create).toHaveBeenCalledTimes(1);
    });

    it.each([
      { label: 'its run has ended', prepare: (): unknown => getRun.mockResolvedValue(failed) },
      {
        label: 'its ticket is gone',
        prepare: (): unknown => waitForTicket.mockResolvedValue(undefined),
      },
    ])(
      'should delete a leftover Job without waiting for the slot it holds when $label',
      async function ({ prepare }) {
        await checked(message, ctx);
        expect([...jobs.store.keys()]).toEqual([name]);

        prepare();
        countRunning.mockClear();

        await expect(restartedFlow(sleep)(message, ctx)).resolves.toBeUndefined();
        expect(jobs.store.size).toBe(0);
        expect(countRunning).not.toHaveBeenCalled();
        expect(jobs.create).toHaveBeenCalledTimes(1);
      },
    );

    it('should reject when the delete fails for a missing ticket, so the message is retried', async function () {
      const error: Error = new Error('Kubernetes API unavailable');

      waitForTicket.mockResolvedValue(undefined);
      jobs.deleteRunning.mockRejectedValueOnce(error);

      await expect(checked(message, ctx)).rejects.toBe(error);
    });

    it('should create nothing when the signal fires as the run check answers', async function () {
      const reason: Error = new Error('rebalance');

      getRun.mockImplementation(async (): Promise<Run> => {
        controller.abort(reason);

        return running;
      });

      await expect(checked(message, ctx)).rejects.toBe(reason);
      expect(jobs.create).not.toHaveBeenCalled();
    });

    it('should stop and keep the Job when the signal fires while the last check waits', async function () {
      const reason: Error = new Error('rebalance');
      // NOTE: the production sleep, which wraps the abort reason in an AbortError.
      const waitingFlow: StationFlow = restartedFlow();

      getRun
        .mockResolvedValueOnce(running)
        .mockResolvedValueOnce(running)
        .mockRejectedValue(NO_ANSWER);

      const handling: Promise<void> = waitingFlow(message, ctx);
      const stopped: Promise<void> = expect(handling).rejects.toMatchObject({
        name: 'AbortError',
        cause: reason,
      });

      await vi.waitFor(() =>
        expect(logger.info).toHaveBeenCalledWith(
          { ticketId, runId, requestId: REQUEST_ID },
          `forge-api unavailable; retrying the run check in ${RETRY_INTERVAL_MS}ms`,
        ),
      );

      controller.abort(reason);
      await stopped;
      expect([...jobs.store.keys()]).toEqual([name]);
    });
  });
});
