import { ApiException, BatchV1Api, V1Job } from '@kubernetes/client-node';
import { JobsRepository } from '../../src/integrations/k8s/k8s.jobs';
import { isJobRunning, labelKeys } from '../../src/integrations/k8s/k8s.labels';
import { TemplateValues } from '../../src/integrations/k8s/k8s.template';
import { ConflictError } from '../../src/helpers/errors';
import { randomUUID } from 'crypto';
import { vi } from 'vitest';

const NAMESPACE = 'grey-mother';
const MANAGED_BY = 'runner-controller';
const PREFIX = 'forge.example.com';
const Labels = labelKeys(PREFIX);
const TEMPLATE: V1Job = {
  apiVersion: 'batch/v1',
  kind: 'Job',
  metadata: { labels: { team: 'forge' }, annotations: { note: 'from-template' } },
  spec: {
    backoffLimit: 6,
    parallelism: 4,
    completions: 4,
    suspend: true,
    manualSelector: true,
    selector: { matchLabels: { team: 'forge' } },
    template: {
      metadata: { labels: { tier: 'worker' } },
      spec: {
        restartPolicy: 'OnFailure',
        automountServiceAccountToken: true,
        nodeSelector: { pool: 'workers' },
        containers: [
          {
            name: 'worker',
            image: 'placeholder',
            resources: { limits: { memory: '1Gi' } },
            env: [
              { name: 'KEEP', value: 'template' },
              { name: 'OVERRIDE', value: 'template' },
            ],
          },
          { name: 'sidecar', image: 'proxy:1' },
        ],
      },
    },
  },
};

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
  const REQUEST_TIMEOUT_MS: number = 10_000;

  let api: ReturnType<typeof mockBatchApi>;
  let jobs: JobsRepository;

  beforeEach(function () {
    api = mockBatchApi();
    jobs = new JobsRepository(
      api as unknown as BatchV1Api,
      NAMESPACE,
      MANAGED_BY,
      PREFIX,
      REQUEST_TIMEOUT_MS,
      () => TEMPLATE,
    );
  });

  describe('buildWorkerJob', function () {
    function build(): V1Job {
      return jobs.buildWorkerJob({
        name: 'fac-123-build-2',
        image: 'busybox:1.37',
        command: ['sh', '-c', 'echo hi'],
        env: { OVERRIDE: 'run', ADDED: 'run' },
        labels: { [Labels.STATION]: 'build', [Labels.MANAGED_BY]: 'someone-else' },
        ttlSecondsAfterFinished: 3600,
      });
    }

    it('should set name, namespace and labels on top of the template', function () {
      expect(build().metadata).toEqual({
        name: 'fac-123-build-2',
        namespace: NAMESPACE,
        annotations: { note: 'from-template' },
        labels: { team: 'forge', [Labels.STATION]: 'build', [Labels.MANAGED_BY]: MANAGED_BY },
      });
      expect(build().spec?.template.metadata?.labels).toEqual({
        tier: 'worker',
        [Labels.STATION]: 'build',
        [Labels.MANAGED_BY]: MANAGED_BY,
      });
    });

    it('should enforce the safety fields whatever the template says', function () {
      const built: V1Job = build();

      expect(built.spec).toMatchObject({
        backoffLimit: 0,
        parallelism: 1,
        completions: 1,
        suspend: false,
        ttlSecondsAfterFinished: 3600,
      });
      expect(built.spec).not.toHaveProperty('selector');
      expect(built.spec).not.toHaveProperty('manualSelector');
      expect(built.spec?.template.spec).toMatchObject({
        restartPolicy: 'Never',
        automountServiceAccountToken: false,
      });
    });

    it('should keep the template pod settings and fill the worker container', function () {
      const podSpec = build().spec?.template.spec;

      expect(podSpec?.nodeSelector).toEqual({ pool: 'workers' });
      expect(podSpec?.containers).toEqual([
        {
          name: 'worker',
          image: 'busybox:1.37',
          command: ['sh', '-c', 'echo hi'],
          resources: { limits: { memory: '1Gi' } },
          env: [
            { name: 'KEEP', value: 'template' },
            { name: 'OVERRIDE', value: 'run' },
            { name: 'ADDED', value: 'run' },
          ],
        },
        { name: 'sidecar', image: 'proxy:1' },
      ]);
    });

    it('should not change the template between builds', function () {
      build();

      expect(TEMPLATE.spec?.backoffLimit).toBe(6);
      expect(TEMPLATE.spec?.template.spec?.containers[0].image).toBe('placeholder');
    });

    it('should keep the template image and its Secret reference when the run gives no image', function () {
      const withSecret = new JobsRepository(
        api as unknown as BatchV1Api,
        NAMESPACE,
        MANAGED_BY,
        PREFIX,
        REQUEST_TIMEOUT_MS,
        () => ({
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
        }),
      );

      expect(
        withSecret.buildWorkerJob({
          name: 'a',
          env: { FORGE_TICKET: 'FAC-123' },
          ttlSecondsAfterFinished: 60,
        }).spec?.template.spec?.containers,
      ).toEqual([
        {
          name: 'worker',
          image: 'forge-run:1',
          envFrom: [{ secretRef: { name: 'forge-worker' } }],
          env: [{ name: 'FORGE_TICKET', value: 'FAC-123' }],
        },
      ]);
    });

    it('should add a worker container when the template has none', function () {
      const bare = new JobsRepository(
        api as unknown as BatchV1Api,
        NAMESPACE,
        MANAGED_BY,
        PREFIX,
        REQUEST_TIMEOUT_MS,
        () => ({
          apiVersion: 'batch/v1',
          kind: 'Job',
          spec: { template: { spec: { containers: [] } } },
        }),
      );

      expect(
        bare.buildWorkerJob({ name: 'a', image: 'busybox', ttlSecondsAfterFinished: 60 }).spec
          ?.template.spec?.containers,
      ).toEqual([{ name: 'worker', image: 'busybox' }]);
    });

    it('should leave the containers alone when the run sets nothing on the worker', function () {
      const agentLike: V1Job = {
        apiVersion: 'batch/v1',
        kind: 'Job',
        spec: {
          template: {
            spec: {
              initContainers: [{ name: 'prepare', image: 'agent:1' }],
              containers: [{ name: 'agent', image: 'agent:1' }],
            },
          },
        },
      };
      const repository = new JobsRepository(
        api as unknown as BatchV1Api,
        NAMESPACE,
        MANAGED_BY,
        PREFIX,
        REQUEST_TIMEOUT_MS,
        () => agentLike,
      );
      const podSpec = repository.buildWorkerJob({ name: 'a', ttlSecondsAfterFinished: 60 }).spec
        ?.template.spec;

      expect(podSpec?.containers).toEqual([{ name: 'agent', image: 'agent:1' }]);
      expect(podSpec?.initContainers).toEqual([{ name: 'prepare', image: 'agent:1' }]);
    });

    it('should keep the template worker image when the run gives none', function () {
      const podSpec = jobs.buildWorkerJob({
        name: 'a',
        env: { ADDED: 'run' },
        ttlSecondsAfterFinished: 60,
      }).spec?.template.spec;

      expect(podSpec?.containers[0]).toMatchObject({ name: 'worker', image: 'placeholder' });
      expect(podSpec?.containers[0].env).toContainEqual({ name: 'ADDED', value: 'run' });
    });

    it('should not add a worker container without an image', function () {
      const bare = new JobsRepository(
        api as unknown as BatchV1Api,
        NAMESPACE,
        MANAGED_BY,
        PREFIX,
        REQUEST_TIMEOUT_MS,
        () => ({
          apiVersion: 'batch/v1',
          kind: 'Job',
          spec: { template: { spec: { containers: [{ name: 'agent', image: 'agent:1' }] } } },
        }),
      );

      expect(() =>
        bare.buildWorkerJob({ name: 'a', env: { A: 'b' }, ttlSecondsAfterFinished: 60 }),
      ).toThrow("has no 'worker' container");
    });

    it("should give the run's template values to the template reader", function () {
      const readTemplate = vi.fn().mockReturnValue(TEMPLATE);
      const repository = new JobsRepository(
        api as unknown as BatchV1Api,
        NAMESPACE,
        MANAGED_BY,
        PREFIX,
        REQUEST_TIMEOUT_MS,
        readTemplate,
      );
      const template: TemplateValues = {
        runId: 'run-1',
        agentType: 'plan',
        model: 'm',
        ticketId: 't-1',
        githubOrg: 'grey-mother',
        runCode: '',
        mcpCode: '',
      };

      repository.buildWorkerJob({ name: 'a', template, ttlSecondsAfterFinished: 60 });
      repository.buildWorkerJob({ name: 'b', image: 'busybox', ttlSecondsAfterFinished: 60 });

      expect(readTemplate).toHaveBeenNthCalledWith(1, template);
      expect(readTemplate).toHaveBeenNthCalledWith(2, undefined);
    });

    it('should make no Job when neither the run nor the template worker gives an image', function () {
      const noImage = new JobsRepository(
        api as unknown as BatchV1Api,
        NAMESPACE,
        MANAGED_BY,
        PREFIX,
        REQUEST_TIMEOUT_MS,
        () => ({
          apiVersion: 'batch/v1',
          kind: 'Job',
          spec: { template: { spec: { containers: [{ name: 'worker' }] } } },
        }),
      );

      expect(() =>
        noImage.buildWorkerJob({ name: 'a', env: { A: 'b' }, ttlSecondsAfterFinished: 60 }),
      ).toThrow("Worker Job 'a' has no image");
    });

    it('should keep a template env var whose name is an Object.prototype key', function () {
      const proto = new JobsRepository(
        api as unknown as BatchV1Api,
        NAMESPACE,
        MANAGED_BY,
        PREFIX,
        REQUEST_TIMEOUT_MS,
        () => ({
          apiVersion: 'batch/v1',
          kind: 'Job',
          spec: {
            template: {
              spec: {
                containers: [{ name: 'worker', env: [{ name: 'constructor', value: 'template' }] }],
              },
            },
          },
        }),
      );

      expect(
        proto.buildWorkerJob({
          name: 'a',
          image: 'busybox',
          env: { ADDED: 'run' },
          ttlSecondsAfterFinished: 60,
        }).spec?.template.spec?.containers[0].env,
      ).toEqual([
        { name: 'constructor', value: 'template' },
        { name: 'ADDED', value: 'run' },
      ]);
    });

    it('should read the template again for every Job', function () {
      const readTemplate = vi
        .fn<() => V1Job>()
        .mockReturnValueOnce(TEMPLATE)
        .mockReturnValueOnce({
          ...TEMPLATE,
          spec: { ...TEMPLATE.spec!, activeDeadlineSeconds: 900 },
        });
      const live = new JobsRepository(
        api as unknown as BatchV1Api,
        NAMESPACE,
        MANAGED_BY,
        PREFIX,
        REQUEST_TIMEOUT_MS,
        readTemplate,
      );
      const spec = { name: 'a', image: 'busybox', ttlSecondsAfterFinished: 60 };

      expect(live.buildWorkerJob(spec).spec?.activeDeadlineSeconds).toBeUndefined();
      expect(live.buildWorkerJob(spec).spec?.activeDeadlineSeconds).toBe(900);
      expect(readTemplate).toHaveBeenCalledTimes(2);
    });

    it('should make no Job when the template cannot be read', function () {
      const broken = new JobsRepository(
        api as unknown as BatchV1Api,
        NAMESPACE,
        MANAGED_BY,
        PREFIX,
        REQUEST_TIMEOUT_MS,
        () => {
          throw new Error('Cannot read the worker Job template');
        },
      );

      expect(() =>
        broken.buildWorkerJob({ name: 'a', image: 'busybox', ttlSecondsAfterFinished: 60 }),
      ).toThrow('Cannot read');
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

    it.each([400, 422])(
      'should turn a %i into a server error that names the template',
      async function (code) {
        const rejection = apiError(code);
        api.createNamespacedJob.mockRejectedValue(rejection);

        const err = await jobs.create(job('a')).catch((caught: unknown) => caught);

        expect(err).not.toBeInstanceOf(ApiException);
        expect(err).toHaveProperty('message', expect.stringContaining('worker Job template'));
        expect(err).toHaveProperty('cause', rejection);
      },
    );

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
    it('should delete with foreground propagation, so the Job stays until its pod is gone', async function () {
      api.deleteNamespacedJob.mockResolvedValue({});

      await expect(jobs.delete('a')).resolves.toBe(true);
      expect(api.deleteNamespacedJob).toHaveBeenCalledWith({
        name: 'a',
        namespace: NAMESPACE,
        propagationPolicy: 'Foreground',
      });
    });

    it('should return false on 404', async function () {
      api.deleteNamespacedJob.mockRejectedValue(apiError(404));

      await expect(jobs.delete('a')).resolves.toBe(false);
    });
  });

  describe('by run', function () {
    let runId: string;
    let selector: string;

    beforeEach(function () {
      runId = randomUUID();
      selector = `${PREFIX}/managed-by=${MANAGED_BY},${PREFIX}/run-id=${runId}`;
      api.deleteNamespacedJob.mockResolvedValue({});
    });

    it.each([
      { label: 'a lower-case', format: (id: string): string => id },
      { label: 'an upper-case', format: (id: string): string => id.toUpperCase() },
    ])('should list by both labels for $label run id', async function ({ format }) {
      const found: V1Job[] = [job('a')];
      const given: string = format(runId);

      api.listNamespacedJob.mockResolvedValue({ items: found });

      await expect(jobs.listByRun(given)).resolves.toEqual(found);
      expect(api.listNamespacedJob).toHaveBeenCalledExactlyOnceWith({
        namespace: NAMESPACE,
        labelSelector: selector,
      });
    });

    it('should delete the pending and active Jobs, and no finished or terminating one', async function () {
      const terminating: V1Job = { metadata: { name: 'gone', deletionTimestamp: new Date() } };

      api.listNamespacedJob.mockResolvedValue({
        items: [
          job('pending'),
          job('complete', [{ type: 'Complete', status: 'True' }]),
          job('failed', [{ type: 'Failed', status: 'True' }]),
          terminating,
          job('active', [{ type: 'SuspensionPolicy', status: 'True' }]),
        ],
      });

      await expect(jobs.deleteRunning(runId)).resolves.toEqual(['pending', 'active']);
      expect(api.listNamespacedJob).toHaveBeenCalledExactlyOnceWith({
        namespace: NAMESPACE,
        labelSelector: selector,
      });

      expect(api.deleteNamespacedJob.mock.calls).toEqual([
        [{ name: 'pending', namespace: NAMESPACE, propagationPolicy: 'Foreground' }],
        [{ name: 'active', namespace: NAMESPACE, propagationPolicy: 'Foreground' }],
      ]);
    });

    it('should resolve no names when the run has no Job', async function () {
      api.listNamespacedJob.mockResolvedValue({ items: [] });

      await expect(jobs.deleteRunning(runId)).resolves.toEqual([]);
      expect(api.deleteNamespacedJob).not.toHaveBeenCalled();
    });

    it('should count a 404 on the delete as deleted', async function () {
      const missing: ApiException<string> = apiError(404);

      api.listNamespacedJob.mockResolvedValue({ items: [job('a')] });
      api.deleteNamespacedJob.mockRejectedValue(missing);

      await expect(jobs.deleteRunning(runId)).resolves.toEqual(['a']);
    });

    it('should throw an error on the second of two deletes', async function () {
      const failure: ApiException<string> = apiError(500);

      api.listNamespacedJob.mockResolvedValue({ items: [job('a'), job('b')] });
      api.deleteNamespacedJob.mockResolvedValueOnce({}).mockRejectedValueOnce(failure);

      await expect(jobs.deleteRunning(runId)).rejects.toBe(failure);
      expect(api.deleteNamespacedJob).toHaveBeenCalledTimes(2);
    });

    it('should throw a failed list and delete nothing', async function () {
      const failure: ApiException<string> = apiError(500);

      api.listNamespacedJob.mockRejectedValue(failure);

      await expect(jobs.deleteRunning(runId)).rejects.toBe(failure);
      expect(api.deleteNamespacedJob).not.toHaveBeenCalled();
    });
  });

  describe('listRuns', function () {
    it('should list the managed Jobs of runs and whether they run', async function () {
      const [active, done]: string[] = [randomUUID(), randomUUID()];
      const labelled = (runId: string, conditions: { type: string; status: string }[]): V1Job => {
        const found: V1Job = {
          metadata: { name: runId, labels: { [Labels.RUN_ID]: runId } },
          status: { conditions },
        } as V1Job;

        return found;
      };

      api.listNamespacedJob.mockResolvedValue({
        items: [
          labelled(active, []),
          labelled(done, [{ type: 'Failed', status: 'True' }]),
          labelled('debug-run', []),
          job('no-label'),
        ],
      });

      await expect(jobs.listRuns()).resolves.toEqual([
        { runId: active, running: true },
        { runId: done, running: false },
      ]);

      expect(api.listNamespacedJob).toHaveBeenCalledExactlyOnceWith({
        namespace: NAMESPACE,
        labelSelector: `${PREFIX}/managed-by=${MANAGED_BY}`,
      });
    });
  });

  describe('by ticket', function () {
    it.each([
      { label: 'a lower-case', format: (id: string): string => id },
      { label: 'an upper-case', format: (id: string): string => id.toUpperCase() },
    ])('should list by both labels for $label ticket id', async function ({ format }) {
      const ticketId: string = randomUUID();
      const found: V1Job[] = [job('a')];
      const given: string = format(ticketId);

      api.listNamespacedJob.mockResolvedValue({ items: found });

      await expect(jobs.listByTicket(given)).resolves.toEqual(found);
      expect(api.listNamespacedJob).toHaveBeenCalledExactlyOnceWith({
        namespace: NAMESPACE,
        labelSelector: `${PREFIX}/managed-by=${MANAGED_BY},${PREFIX}/ticket-id=${ticketId}`,
      });
    });

    it('should throw a failed list', async function () {
      const ticketId: string = randomUUID();
      const failure: ApiException<string> = apiError(500);

      api.listNamespacedJob.mockRejectedValue(failure);

      await expect(jobs.listByTicket(ticketId)).rejects.toBe(failure);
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

  describe('request timeout', function () {
    beforeEach(function () {
      vi.useFakeTimers();
    });

    afterEach(function () {
      vi.useRealTimers();
    });

    it.each([
      { method: 'create', call: (repo: JobsRepository): Promise<unknown> => repo.create(job('a')) },
      { method: 'get', call: (repo: JobsRepository): Promise<unknown> => repo.get('a') },
      { method: 'delete', call: (repo: JobsRepository): Promise<unknown> => repo.delete('a') },
      {
        method: 'countRunning',
        call: (repo: JobsRepository): Promise<unknown> => repo.countRunning(),
      },
    ])('should reject $method when the API server never answers', async function ({ call }) {
      const never: Promise<never> = new Promise<never>((): void => {});

      api.createNamespacedJob.mockReturnValue(never);
      api.readNamespacedJob.mockReturnValue(never);
      api.listNamespacedJob.mockReturnValue(never);
      api.deleteNamespacedJob.mockReturnValue(never);

      const result: Promise<unknown> = call(jobs);
      const rejected: Promise<void> = expect(result).rejects.toThrow(
        `No answer within ${REQUEST_TIMEOUT_MS}ms`,
      );

      await vi.advanceTimersByTimeAsync(REQUEST_TIMEOUT_MS);
      await rejected;
    });
  });
});

describe('isJobRunning', function () {
  it('should treat a Job being deleted as not running', function () {
    const deleting: V1Job = { metadata: { name: 'a', deletionTimestamp: new Date() } };

    expect(isJobRunning(deleting)).toBe(false);
  });
});
