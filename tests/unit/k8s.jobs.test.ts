import { ApiException, BatchV1Api, V1Job } from '@kubernetes/client-node';
import { JobsRepository } from '../../src/integrations/k8s/k8s.jobs';
import { isJobRunning, labelKeys } from '../../src/integrations/k8s/k8s.labels';
import { ConflictError } from '../../src/helpers/errors';
import { vi } from 'vitest';

const NAMESPACE = 'forge';
const MANAGED_BY = 'runner-controller';
const PREFIX = 'forge.example.com';
const Labels = labelKeys(PREFIX);

function apiError(code: number): ApiException<string> {
  return new ApiException(code, `HTTP ${code}`, '', {});
}

function job(name: string, conditions: { type: string; status: string }[] = []): V1Job {
  return { metadata: { name }, status: { conditions } } as V1Job;
}

function mockBatchApi() {
  return {
    createNamespacedJob: vi.fn(),
    readNamespacedJob: vi.fn(),
    listNamespacedJob: vi.fn(),
    deleteNamespacedJob: vi.fn(),
  };
}

describe('JobsRepository', function () {
  let api: ReturnType<typeof mockBatchApi>;
  let jobs: JobsRepository;

  beforeEach(function () {
    api = mockBatchApi();
    jobs = new JobsRepository(api as unknown as BatchV1Api, NAMESPACE, MANAGED_BY, PREFIX);
  });

  describe('buildWorkerJob', function () {
    it('should build a one-shot Job with the managed-by label and no pod token', function () {
      const built: V1Job = jobs.buildWorkerJob({
        name: 'fac-123-build-2',
        image: 'busybox:1.37',
        command: ['sh', '-c', 'echo hi'],
        labels: { [Labels.STATION]: 'build', [Labels.MANAGED_BY]: 'someone-else' },
        ttlSecondsAfterFinished: 3600,
      });

      expect(built.metadata).toEqual({
        name: 'fac-123-build-2',
        namespace: NAMESPACE,
        labels: { [Labels.STATION]: 'build', [Labels.MANAGED_BY]: MANAGED_BY },
      });
      expect(built.spec).toMatchObject({ backoffLimit: 0, ttlSecondsAfterFinished: 3600 });
      expect(built.spec?.template.spec).toMatchObject({
        restartPolicy: 'Never',
        automountServiceAccountToken: false,
        containers: [{ name: 'worker', image: 'busybox:1.37', command: ['sh', '-c', 'echo hi'] }],
      });
      expect(built.spec?.template.metadata?.labels?.[Labels.MANAGED_BY]).toBe(MANAGED_BY);
    });
  });

  describe('create', function () {
    it('should create the Job in the configured namespace', async function () {
      const body: V1Job = job('a');
      api.createNamespacedJob.mockResolvedValue(body);

      await expect(jobs.create(body)).resolves.toBe(body);
      expect(api.createNamespacedJob).toHaveBeenCalledWith({ namespace: NAMESPACE, body });
    });

    it('should turn a 409 into a ConflictError', async function () {
      api.createNamespacedJob.mockRejectedValue(apiError(409));

      await expect(jobs.create(job('a'))).rejects.toBeInstanceOf(ConflictError);
    });

    it('should rethrow other errors', async function () {
      api.createNamespacedJob.mockRejectedValue(apiError(403));

      await expect(jobs.create(job('a'))).rejects.toBeInstanceOf(ApiException);
    });
  });

  describe('get', function () {
    it('should return undefined on 404', async function () {
      api.readNamespacedJob.mockRejectedValue(apiError(404));

      await expect(jobs.get('missing')).resolves.toBeUndefined();
    });
  });

  describe('delete', function () {
    it('should delete with background propagation so the pods go too', async function () {
      api.deleteNamespacedJob.mockResolvedValue({});

      await expect(jobs.delete('a')).resolves.toBe(true);
      expect(api.deleteNamespacedJob).toHaveBeenCalledWith({
        name: 'a',
        namespace: NAMESPACE,
        propagationPolicy: 'Background',
      });
    });

    it('should return false on 404', async function () {
      api.deleteNamespacedJob.mockRejectedValue(apiError(404));

      await expect(jobs.delete('a')).resolves.toBe(false);
    });
  });

  describe('countRunning', function () {
    it('should count managed Jobs that are neither Complete nor Failed', async function () {
      api.listNamespacedJob.mockResolvedValue({
        items: [
          job('pending'),
          job('active', [{ type: 'SuspensionPolicy', status: 'True' }]),
          job('complete', [{ type: 'Complete', status: 'True' }]),
          job('failed', [{ type: 'Failed', status: 'True' }]),
          job('not-yet-failed', [{ type: 'Failed', status: 'False' }]),
        ],
      });

      await expect(jobs.countRunning()).resolves.toBe(3);
      expect(api.listNamespacedJob).toHaveBeenCalledWith({
        namespace: NAMESPACE,
        labelSelector: `forge.example.com/managed-by=${MANAGED_BY}`,
      });
    });
  });
});

describe('isJobRunning', function () {
  it('should treat a Job being deleted as not running', function () {
    const deleting: V1Job = { metadata: { name: 'a', deletionTimestamp: new Date() } };

    expect(isJobRunning(deleting)).toBe(false);
  });
});
