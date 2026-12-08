import { K8sController } from '../../src/servers/k8s/k8s.controller';
import { JobsRepository } from '../../src/integrations/k8s/k8s.jobs';
import { PodsRepository } from '../../src/integrations/k8s/k8s.pods';
import { BadRequestError, NotFoundError } from '../../src/helpers/errors';
import HttpStatusCodes from 'http-status-codes';
import { V1Job } from '@kubernetes/client-node';
import { Context } from 'koa';
import { vi } from 'vitest';

function context(fields: Partial<Context> & { body?: unknown } = {}): Context {
  const { body, ...rest } = fields;

  return { query: {}, params: {}, request: { body }, ...rest } as unknown as Context;
}

describe('K8sController', function () {
  const jobs = {
    buildWorkerJob: vi.fn(),
    create: vi.fn(),
    get: vi.fn(),
    list: vi.fn(),
    delete: vi.fn(),
    countRunning: vi.fn(),
  };
  const pods = { get: vi.fn(), list: vi.fn(), listForJob: vi.fn() };
  const controller = new K8sController(
    jobs as unknown as JobsRepository,
    pods as unknown as PodsRepository,
    3600,
  );

  beforeEach(function () {
    vi.resetAllMocks();
  });

  it('should create a Job with the configured TTL and answer 201', async function () {
    const created: V1Job = { metadata: { name: 'fac-1-build-1' }, status: {} };
    jobs.buildWorkerJob.mockReturnValue(created);
    jobs.create.mockResolvedValue(created);
    const ctx = context({ body: { name: 'fac-1-build-1', image: 'busybox:1.37' } });

    await controller.createJob(ctx);

    expect(jobs.buildWorkerJob).toHaveBeenCalledWith({
      name: 'fac-1-build-1',
      image: 'busybox:1.37',
      ttlSecondsAfterFinished: 3600,
    });
    expect(ctx.status).toBe(HttpStatusCodes.CREATED);
    expect(ctx.body).toMatchObject({ name: 'fac-1-build-1', running: true });
  });

  it('should reject an invalid Job name with a 400', async function () {
    const ctx = context({ body: { name: 'Not_Valid', image: 'busybox' } });

    await expect(controller.createJob(ctx)).rejects.toBeInstanceOf(BadRequestError);
    expect(jobs.create).not.toHaveBeenCalled();
  });

  it('should reject unknown fields with a 400', async function () {
    const ctx = context({ body: { name: 'a', image: 'busybox', privileged: true } });

    await expect(controller.createJob(ctx)).rejects.toBeInstanceOf(BadRequestError);
  });

  it('should reject an empty command or args with a 400', async function () {
    for (const extra of [{ command: [] }, { args: [] }]) {
      const ctx = context({ body: { name: 'a', image: 'busybox', ...extra } });

      await expect(controller.createJob(ctx)).rejects.toBeInstanceOf(BadRequestError);
    }
    expect(jobs.create).not.toHaveBeenCalled();
  });

  it('should answer 404 for a missing Job', async function () {
    jobs.get.mockResolvedValue(undefined);

    await expect(
      controller.getJob(context({ params: { name: 'missing' } } as Partial<Context>)),
    ).rejects.toBeInstanceOf(NotFoundError);
  });

  it('should answer 404 when deleting a missing Job', async function () {
    jobs.delete.mockResolvedValue(false);

    await expect(
      controller.deleteJob(context({ params: { name: 'missing' } } as Partial<Context>)),
    ).rejects.toBeInstanceOf(NotFoundError);
  });

  it('should return the running count', async function () {
    jobs.countRunning.mockResolvedValue(4);
    const ctx = context();

    await controller.countRunningJobs(ctx);

    expect(ctx.body).toEqual({ running: 4 });
  });

  it('should pass the label selector through when listing pods', async function () {
    pods.list.mockResolvedValue([]);
    const ctx = context({ query: { labelSelector: 'app=x' } } as Partial<Context>);

    await controller.listPods(ctx);

    expect(pods.list).toHaveBeenCalledWith('app=x');
    expect(ctx.body).toEqual([]);
  });
});
