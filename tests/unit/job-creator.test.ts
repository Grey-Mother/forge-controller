import { StationJobRequest, StationJobResult } from '../../src/runner/runner.types';
import { LabelKeys, labelKeys } from '../../src/integrations/k8s/k8s.labels';
import { ApiException, BatchV1Api, V1Job } from '@kubernetes/client-node';
import { JobsRepository } from '../../src/integrations/k8s/k8s.jobs';
import { JobCreator } from '../../src/runner/job-creator';
import { ConflictError } from '../../src/helpers/errors';
import { jobName } from '../../src/runner/job-name';
import HttpStatusCodes from 'http-status-codes';
import { randomUUID } from 'crypto';
import { Mock, vi } from 'vitest';

// NOTE: logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
vi.mock('../../src/helpers/logger', () => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

const TTL_SECONDS: number = 3600;
const LABEL_PREFIX: string = 'forge';
const TEMPLATE: V1Job = {
  apiVersion: 'batch/v1',
  kind: 'Job',
  spec: {
    template: {
      spec: {
        containers: [
          {
            name: 'worker',
            image: 'forge-run:1',
            envFrom: [{ secretRef: { name: 'forge-worker' } }],
          },
        ],
      },
    },
  },
};

interface JobsMock {
  labels: LabelKeys;
  buildWorkerJob: Mock<(spec: { name: string }) => V1Job>;
  create: Mock<(job: V1Job) => Promise<V1Job>>;
}

function mockJobs(): JobsMock {
  const jobs: JobsMock = {
    labels: labelKeys(LABEL_PREFIX),
    buildWorkerJob: vi.fn((spec: { name: string }): V1Job => ({ metadata: { name: spec.name } })),
    create: vi.fn(async (job: V1Job): Promise<V1Job> => job),
  };

  return jobs;
}

function apiError(code: number): ApiException<string> {
  const error: ApiException<string> = new ApiException(code, `HTTP ${code}`, '', {});

  return error;
}

describe('JobCreator', function () {
  let jobs: JobsMock;
  let creator: JobCreator;
  let request: StationJobRequest;
  let runId: string;

  beforeEach(function () {
    jobs = mockJobs();
    creator = new JobCreator(jobs, { ttlSecondsAfterFinished: TTL_SECONDS });
    runId = randomUUID();
    request = { runId, ticket: 'FAC-123', station: 'build', attempt: 2 };
  });

  it('should build the worker Job from the run and create it', async function () {
    const name: string = jobName(request);
    const result: StationJobResult = await creator.createForStation(request);

    expect(result).toEqual({ name, created: true });
    expect(jobs.buildWorkerJob).toHaveBeenCalledWith({
      name,
      env: {
        FORGE_RUN_ID: runId,
        FORGE_TICKET: 'FAC-123',
        FORGE_STATION: 'build',
        FORGE_ATTEMPT: '2',
      },
      labels: { 'forge/run-id': runId },
      ttlSecondsAfterFinished: TTL_SECONDS,
    });

    expect(jobs.create).toHaveBeenCalledWith({ metadata: { name } });
  });

  it('should count an existing Job as created, so a redelivery starts no second worker', async function () {
    const name: string = jobName(request);
    const conflict: ConflictError = new ConflictError(`Job '${name}' already exists`);

    jobs.create.mockResolvedValueOnce({ metadata: { name } }).mockRejectedValueOnce(conflict);

    const first: StationJobResult = await creator.createForStation(request);
    const second: StationJobResult = await creator.createForStation({ ...request });

    expect(first).toEqual({ name, created: true });
    expect(second).toEqual({ name, created: false });
    expect(jobs.create).toHaveBeenCalledTimes(2);
  });

  it.each([
    { label: 'a server error', error: apiError(HttpStatusCodes.INTERNAL_SERVER_ERROR) },
    { label: 'a rejected template', error: new Error('Kubernetes rejected worker Job') },
  ])('should throw on $label', async function ({ error }) {
    jobs.create.mockRejectedValue(error);

    const result: Promise<StationJobResult> = creator.createForStation(request);

    await expect(result).rejects.toBe(error);
  });

  it('should throw without creating when the template cannot be read', async function () {
    const error: Error = new Error('Cannot read the worker Job template');

    jobs.buildWorkerJob.mockImplementation((): V1Job => {
      throw error;
    });

    const result: Promise<StationJobResult> = creator.createForStation(request);

    await expect(result).rejects.toBe(error);
    expect(jobs.create).not.toHaveBeenCalled();
  });

  describe('with the real JobsRepository', function () {
    let createNamespacedJob: Mock<(args: { body: V1Job }) => Promise<V1Job>>;
    let real: JobCreator;

    beforeEach(function () {
      createNamespacedJob = vi.fn(async ({ body }: { body: V1Job }): Promise<V1Job> => body);
      const batchApi: BatchV1Api = { createNamespacedJob } as unknown as BatchV1Api;
      const repository: JobsRepository = new JobsRepository(
        batchApi,
        'grey-mother',
        'runner-controller',
        LABEL_PREFIX,
        () => TEMPLATE,
      );

      real = new JobCreator(repository, { ttlSecondsAfterFinished: TTL_SECONDS });
    });

    it('should send the run env and run-id label next to the template image and Secret', async function () {
      const name: string = jobName(request);

      await real.createForStation(request);

      const body: V1Job = createNamespacedJob.mock.calls[0][0].body;

      expect(body.metadata?.name).toBe(name);
      expect(body.metadata?.labels).toEqual({
        'forge/run-id': runId,
        'forge/managed-by': 'runner-controller',
      });

      expect(body.spec?.template.metadata?.labels).toEqual(body.metadata?.labels);
      expect(body.spec?.template.spec?.containers).toEqual([
        {
          name: 'worker',
          image: 'forge-run:1',
          envFrom: [{ secretRef: { name: 'forge-worker' } }],
          env: [
            { name: 'FORGE_RUN_ID', value: runId },
            { name: 'FORGE_TICKET', value: 'FAC-123' },
            { name: 'FORGE_STATION', value: 'build' },
            { name: 'FORGE_ATTEMPT', value: '2' },
          ],
        },
      ]);
    });

    it('should resolve created false when Kubernetes answers 409', async function () {
      const name: string = jobName(request);
      const conflict: ApiException<string> = apiError(HttpStatusCodes.CONFLICT);

      createNamespacedJob.mockRejectedValue(conflict);

      const result: StationJobResult = await real.createForStation(request);

      expect(result).toEqual({ name, created: false });
    });
  });
});
