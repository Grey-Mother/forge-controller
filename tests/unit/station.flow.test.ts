import { LabelKeys, labelKeys } from '../../src/integrations/k8s/k8s.labels';
import { Ticket } from '../../src/integrations/forge-api/forge-api.client';
import { WorkerJobSpec } from '../../src/integrations/k8s/k8s.jobs';
import { StationRequested } from '../../src/runner/station.message';
import { StationJobRequest } from '../../src/runner/runner.types';
import { createStationFlow } from '../../src/runner/station.flow';
import { JobCreatorConfig } from '../../src/runner/runner.types';
import { StationJobResult } from '../../src/runner/runner.types';
import { StationFlow } from '../../src/runner/station.consumer';
import { JobCreator } from '../../src/runner/job-creator';
import { ConflictError } from '../../src/helpers/errors';
import { CapacityGate } from '../../src/runner/capacity';
import { jobName } from '../../src/runner/job-name';
import { V1Job } from '@kubernetes/client-node';
import { randomUUID } from 'crypto';
import { Mock, vi } from 'vitest';

// NOTE: logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const { logger } = vi.hoisted(() => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

vi.mock('../../src/helpers/logger', () => ({ logger }));

describe('createStationFlow', function () {
  const MAX_WORKERS: number = 2;
  const RETRY_INTERVAL_MS: number = 15_000;
  const REQUEST_ID: string = 'forge.station.requested-0-42';
  const CREATED_LOG: string = 'Worker Job exists; committing the request';

  let runId: string;
  let ticketId: string;
  let message: StationRequested;
  let ticket: Ticket;
  let controller: AbortController;
  let waitForTicket: Mock<() => Promise<Ticket | undefined>>;
  let countRunning: Mock<() => Promise<number>>;
  let sleep: Mock<(ms: number, signal?: AbortSignal) => Promise<void>>;
  let createForStation: Mock<(message: StationRequested) => Promise<StationJobResult>>;
  let flow: StationFlow;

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
    };
    ticket = { id: ticketId, key: 'GM-42', title: 't', status: 'ready', repositories: [] };
    controller = new AbortController();
    waitForTicket = vi.fn(async (): Promise<Ticket | undefined> => ticket);
    countRunning = vi.fn(async (): Promise<number> => MAX_WORKERS - 1);
    sleep = vi.fn(async (): Promise<void> => undefined);
    createForStation = vi.fn(async (): Promise<StationJobResult> => ({
      name: 'gm-42-build-1',
      created: true,
    }));

    const capacity: CapacityGate = new CapacityGate(
      { countRunning },
      { maxWorkers: MAX_WORKERS, retryIntervalMs: RETRY_INTERVAL_MS },
      sleep,
    );

    flow = createStationFlow({
      ticketCheck: { waitForTicket },
      capacity,
      jobCreator: { createForStation },
    });
  });

  it('should resolve with no count and no Job when the ticket is not found', async function () {
    waitForTicket.mockResolvedValue(undefined);

    await expect(
      flow(message, { requestId: REQUEST_ID, signal: controller.signal }),
    ).resolves.toBeUndefined();
    expect(waitForTicket).toHaveBeenCalledWith(
      { ticketId, requestId: REQUEST_ID },
      { signal: controller.signal },
    );
    expect(countRunning).not.toHaveBeenCalled();
    expect(createForStation).not.toHaveBeenCalled();
  });

  it('should create the Job at once when there is room, then resolve', async function () {
    await expect(
      flow(message, { requestId: REQUEST_ID, signal: controller.signal }),
    ).resolves.toBeUndefined();
    expect(countRunning).toHaveBeenCalledTimes(1);
    expect(sleep).not.toHaveBeenCalled();
    expect(createForStation).toHaveBeenCalledTimes(1);
    expect(createForStation).toHaveBeenCalledWith(message);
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
      .mockResolvedValueOnce(MAX_WORKERS - 1);

    await expect(
      flow(message, { requestId: REQUEST_ID, signal: controller.signal }),
    ).resolves.toBeUndefined();
    expect(countRunning).toHaveBeenCalledTimes(3);
    expect(sleep.mock.calls).toEqual([
      [RETRY_INTERVAL_MS, controller.signal],
      [RETRY_INTERVAL_MS, controller.signal],
    ]);
    expect(createForStation).toHaveBeenCalledTimes(1);
  });

  it('should wait as if full when the count fails, then create', async function () {
    countRunning.mockRejectedValueOnce(new Error('Kubernetes API unavailable'));

    await expect(
      flow(message, { requestId: REQUEST_ID, signal: controller.signal }),
    ).resolves.toBeUndefined();
    expect(countRunning).toHaveBeenCalledTimes(2);
    expect(sleep).toHaveBeenCalledExactlyOnceWith(RETRY_INTERVAL_MS, controller.signal);
    expect(createForStation).toHaveBeenCalledTimes(1);
  });

  it('should stop waiting for room and create nothing when the signal fires', async function () {
    const reason: Error = new Error('rebalance');
    // NOTE: the real sleep, so the wait rejects as it does in production.
    const capacity: CapacityGate = new CapacityGate(
      { countRunning },
      { maxWorkers: MAX_WORKERS, retryIntervalMs: RETRY_INTERVAL_MS },
    );
    const waiting: StationFlow = createStationFlow({
      ticketCheck: { waitForTicket },
      capacity,
      jobCreator: { createForStation },
    });

    countRunning.mockResolvedValue(MAX_WORKERS);

    const running: Promise<void> = waiting(message, {
      requestId: REQUEST_ID,
      signal: controller.signal,
    });

    await vi.waitFor(() => expect(countRunning).toHaveBeenCalled());
    controller.abort(reason);

    await expect(running).rejects.toMatchObject({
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

      return MAX_WORKERS - 1;
    });

    await expect(flow(message, { requestId: REQUEST_ID, signal: controller.signal })).rejects.toBe(
      reason,
    );
    expect(createForStation).not.toHaveBeenCalled();
  });

  it('should reject with the abort reason when the signal fired before the ticket was found', async function () {
    const reason: Error = new Error('rebalance');

    waitForTicket.mockImplementation(async (): Promise<Ticket> => {
      controller.abort(reason);

      return ticket;
    });

    await expect(flow(message, { requestId: REQUEST_ID, signal: controller.signal })).rejects.toBe(
      reason,
    );
    expect(countRunning).not.toHaveBeenCalled();
  });

  it('should reject when the ticket check rejects', async function () {
    const error: Error = new Error('aborted');

    waitForTicket.mockRejectedValue(error);

    await expect(flow(message, { requestId: REQUEST_ID, signal: controller.signal })).rejects.toBe(
      error,
    );
    expect(createForStation).not.toHaveBeenCalled();
  });

  describe('with the real JobCreator over in-memory Jobs', function () {
    const LABEL_PREFIX: string = 'forge';
    const CREATOR_CONFIG: JobCreatorConfig = {
      ttlSecondsAfterFinished: 3600,
      activeDeadlineSeconds: 3600,
      defaultModel: () => 'claude-opus-5-5',
    };

    interface MemoryJobs {
      store: Map<string, V1Job>;
      labels: LabelKeys;
      buildWorkerJob: Mock<(spec: WorkerJobSpec) => V1Job>;
      create: Mock<(job: V1Job) => Promise<V1Job>>;
      get: Mock<(name: string) => Promise<V1Job | undefined>>;
    }

    // NOTE: create checks and inserts with no await between, as the API server's AlreadyExists does.
    function memoryJobs(): MemoryJobs {
      const store: Map<string, V1Job> = new Map();
      const jobs: MemoryJobs = {
        store,
        labels: labelKeys(LABEL_PREFIX),
        buildWorkerJob: vi.fn(({ name, labels }: WorkerJobSpec): V1Job => ({
          metadata: { name, labels },
        })),
        create: vi.fn(async (job: V1Job): Promise<V1Job> => {
          const name: string = job.metadata?.name ?? '';

          if (store.has(name)) throw new ConflictError(`Job '${name}' already exists`);

          store.set(name, job);

          return job;
        }),
        get: vi.fn(async (name: string): Promise<V1Job | undefined> => store.get(name)),
      };

      return jobs;
    }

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
        jobCreator,
      });

      return restarted;
    }

    let jobs: MemoryJobs;
    let name: string;

    beforeEach(function () {
      const request: StationJobRequest = { runId, ticket: 'GM-42', station: 'build', attempt: 1 };

      jobs = memoryJobs();
      name = jobName(request);
    });

    it('should start one worker when a crash before commit redelivers the message', async function () {
      const signal: AbortSignal = controller.signal;

      await expect(
        restartedFlow(jobs)(message, { requestId: REQUEST_ID, signal }),
      ).resolves.toBeUndefined();
      await expect(
        restartedFlow(jobs)({ ...message }, { requestId: REQUEST_ID, signal }),
      ).resolves.toBeUndefined();

      expect(jobs.create).toHaveBeenCalledTimes(2);
      expect([...jobs.store.keys()]).toEqual([name]);
      expect(logger.info).toHaveBeenCalledWith(
        expect.objectContaining({ job: name, created: true, runId }),
        CREATED_LOG,
      );
      expect(logger.info).toHaveBeenCalledWith(
        expect.objectContaining({ job: name, created: false, runId }),
        CREATED_LOG,
      );
    });

    it('should start one worker when two flows take the same message at once', async function () {
      const signal: AbortSignal = controller.signal;
      const both: Promise<void[]> = Promise.all([
        restartedFlow(jobs)(message, { requestId: REQUEST_ID, signal }),
        restartedFlow(jobs)({ ...message }, { requestId: REQUEST_ID, signal }),
      ]);

      await expect(both).resolves.toEqual([undefined, undefined]);
      expect(jobs.create).toHaveBeenCalledTimes(2);
      expect([...jobs.store.keys()]).toEqual([name]);
    });

    it('should reject when Kubernetes rejects the Job', async function () {
      const error: Error = new Error('Kubernetes rejected worker Job');

      jobs.create.mockRejectedValue(error);

      await expect(
        restartedFlow(jobs)(message, { requestId: REQUEST_ID, signal: controller.signal }),
      ).rejects.toBe(error);
    });

    it('should reject when the existing Job is gone', async function () {
      jobs.create.mockRejectedValue(new ConflictError(`Job '${name}' already exists`));

      await expect(
        restartedFlow(jobs)(message, { requestId: REQUEST_ID, signal: controller.signal }),
      ).rejects.toThrow(`Job '${name}' is gone or being deleted; retry the run`);
    });

    it('should reject when the existing Job belongs to another run', async function () {
      const otherRunId: string = randomUUID();

      jobs.store.set(name, { metadata: { name, labels: { 'forge/run-id': otherRunId } } });

      await expect(
        restartedFlow(jobs)(message, { requestId: REQUEST_ID, signal: controller.signal }),
      ).rejects.toThrow(`Job '${name}' belongs to run '${otherRunId}', not '${runId}'`);
      expect(jobs.store.size).toBe(1);
    });
  });
});
