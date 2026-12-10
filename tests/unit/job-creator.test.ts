import { ApiException, V1Job } from '@kubernetes/client-node';
import { StationJobRequest } from '../../src/runner/runner.types';
import { JobCreator } from '../../src/runner/job-creator';
import { ConflictError } from '../../src/helpers/errors';
import { jobName } from '../../src/runner/job-name';
import { vi } from 'vitest';

// logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
vi.mock('../../src/helpers/logger', () => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

const TTL_SECONDS: number = 3600;

function mockJobs() {
  return {
    buildWorkerJob: vi.fn((spec: { name: string }): V1Job => ({ metadata: { name: spec.name } })),
    create: vi.fn(async (job: V1Job): Promise<V1Job> => job),
  };
}

describe('JobCreator', function () {
  let jobs: ReturnType<typeof mockJobs>;
  let creator: JobCreator;
  let request: StationJobRequest;

  beforeEach(function () {
    jobs = mockJobs();
    creator = new JobCreator(jobs, { ttlSecondsAfterFinished: TTL_SECONDS });
    request = { ticket: 'FAC-123', station: 'build', attempt: 2 };
  });

  it('should build the worker Job from the run and create it', async function () {
    const name: string = jobName(request);

    await expect(creator.createForStation(request)).resolves.toEqual({ name, created: true });
    expect(jobs.buildWorkerJob).toHaveBeenCalledWith({
      name,
      env: { FORGE_TICKET: 'FAC-123', FORGE_STATION: 'build', FORGE_ATTEMPT: '2' },
      ttlSecondsAfterFinished: TTL_SECONDS,
    });
    expect(jobs.create).toHaveBeenCalledWith({ metadata: { name } });
  });

  it('should count an existing Job as created, so a redelivery starts no second worker', async function () {
    const name: string = jobName(request);
    const existing: Set<string> = new Set();

    jobs.create.mockImplementation(async (job: V1Job): Promise<V1Job> => {
      const jobName: string = job.metadata?.name ?? '';

      if (existing.has(jobName)) throw new ConflictError(`Job '${jobName}' already exists`);
      existing.add(jobName);

      return job;
    });

    await expect(creator.createForStation(request)).resolves.toEqual({ name, created: true });
    await expect(creator.createForStation({ ...request })).resolves.toEqual({
      name,
      created: false,
    });
    expect(existing).toEqual(new Set([name]));
  });

  it.each([
    { label: 'a server error', error: new ApiException(500, 'HTTP 500', '', {}) },
    { label: 'a rejected template', error: new Error('Kubernetes rejected worker Job') },
  ])('should throw on $label', async function ({ error }) {
    jobs.create.mockRejectedValue(error);

    await expect(creator.createForStation(request)).rejects.toBe(error);
  });
});
