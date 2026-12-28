import { K8sController } from '../../src/servers/k8s/k8s.controller';
import { JobsRepository } from '../../src/integrations/k8s/k8s.jobs';
import { PodsRepository } from '../../src/integrations/k8s/k8s.pods';
import { loadJobTemplate, TemplateValueError } from '../../src/integrations/k8s/k8s.template';
import { BadRequestError, NotFoundError, TooManyRequestsError } from '../../src/helpers/errors';
import { CapacityGate } from '../../src/runner/capacity';
import HttpStatusCodes from 'http-status-codes';
import { BatchV1Api, V1Job } from '@kubernetes/client-node';
import { Context } from 'koa';
import { vi } from 'vitest';
import { join } from 'path';

// logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
vi.mock('../../src/helpers/logger', () => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

function context(fields: Partial<Context> & { body?: unknown } = {}): Context {
  const { body, ...rest } = fields;

  return {
    query: {},
    params: {},
    request: { body },
    set: vi.fn(),
    ...rest,
  } as unknown as Context;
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
  const defaultModel = vi.fn<() => string>();
  const controller = new K8sController(
    jobs as unknown as JobsRepository,
    pods as unknown as PodsRepository,
    new CapacityGate(jobs, { maxWorkers: 2, retryIntervalMs: 15_000 }),
    3600,
    defaultModel,
  );

  beforeEach(function () {
    vi.resetAllMocks();
    defaultModel.mockReturnValue('default-model');
  });

  it('should create a Job with the configured TTL and answer 201', async function () {
    const created: V1Job = { metadata: { name: 'fac-1-build-1' }, status: {} };
    jobs.buildWorkerJob.mockReturnValue(created);
    jobs.create.mockResolvedValue(created);
    jobs.countRunning.mockResolvedValue(1);
    const ctx = context({ body: { name: 'fac-1-build-1', image: 'busybox:1.37' } });

    await controller.createJob(ctx);

    expect(jobs.buildWorkerJob).toHaveBeenCalledWith({
      name: 'fac-1-build-1',
      image: 'busybox:1.37',
      // What the request leaves out: the Job's name is the run id, the model is the template's.
      template: {
        runId: 'fac-1-build-1',
        agentType: '',
        model: 'default-model',
        ticketId: '',
        githubOrg: '',
        runCode: '',
        mcpCode: '',
      },
      ttlSecondsAfterFinished: 3600,
    });
    expect(ctx.status).toBe(HttpStatusCodes.CREATED);
    expect(ctx.body).toMatchObject({ name: 'fac-1-build-1', running: true });
    expect(ctx.set).toHaveBeenCalledWith('X-RateLimit-Limit', '2');
    expect(ctx.set).toHaveBeenCalledWith('X-RateLimit-Remaining', '1');
  });

  it("should create a Job without an image, from the request's template values", async function () {
    jobs.create.mockResolvedValue({ metadata: { name: 'run-1' }, status: {} });
    jobs.countRunning.mockResolvedValue(0);
    const ticketId: string = '9b2e6c1d-0a3f-4c8b-8e7d-5f4a2b1c9d07';
    const ctx = context({
      body: {
        name: 'run-1',
        agentType: 'plan',
        model: 'anthropic/claude-opus-5-5',
        ticketId,
        githubOrg: 'grey-mother',
      },
    });

    await controller.createJob(ctx);

    expect(jobs.buildWorkerJob).toHaveBeenCalledWith({
      name: 'run-1',
      template: {
        runId: 'run-1',
        agentType: 'plan',
        model: 'anthropic/claude-opus-5-5',
        ticketId,
        githubOrg: 'grey-mother',
        runCode: '',
        mcpCode: '',
      },
      ttlSecondsAfterFinished: 3600,
    });
    expect(defaultModel).not.toHaveBeenCalled();
    expect(ctx.status).toBe(HttpStatusCodes.CREATED);
  });

  it('should answer 400, naming the field, when a value cannot fill the template', async function () {
    jobs.buildWorkerJob.mockImplementation(() => {
      throw new TemplateValueError('agentType', '__AGENT_TYPE__', 'lower-case letters');
    });
    const ctx = context({ body: { name: 'run-1' } });

    await expect(controller.createJob(ctx)).rejects.toMatchObject({
      statusCode: HttpStatusCodes.BAD_REQUEST,
      message:
        "Cannot fill __AGENT_TYPE__ of the worker Job template: must be lower-case letters (the request's 'agentType')",
    });
    // Before the capacity check: a request that can never work is not told to retry.
    expect(jobs.countRunning).not.toHaveBeenCalled();
    expect(jobs.create).not.toHaveBeenCalled();
  });

  it('should leave a broken template a server error', async function () {
    const broken: Error = new Error('The worker Job template has a placeholder that is not known');
    jobs.buildWorkerJob.mockImplementation(() => {
      throw broken;
    });

    await expect(controller.createJob(context({ body: { name: 'run-1' } }))).rejects.toBe(broken);
    expect(jobs.create).not.toHaveBeenCalled();
  });

  it('should refuse with 429 and Retry-After when max_workers Jobs are running', async function () {
    jobs.countRunning.mockResolvedValue(2);
    const ctx = context({ body: { name: 'fac-1-build-1', image: 'busybox:1.37' } });

    await expect(controller.createJob(ctx)).rejects.toBeInstanceOf(TooManyRequestsError);
    expect(ctx.set).toHaveBeenCalledWith('Retry-After', '15');
    expect(ctx.set).toHaveBeenCalledWith('X-RateLimit-Limit', '2');
    expect(ctx.set).toHaveBeenCalledWith('X-RateLimit-Remaining', '0');
    expect(jobs.create).not.toHaveBeenCalled();
  });

  it('should report the capacity decision', async function () {
    jobs.countRunning.mockResolvedValue(2);
    const ctx = context();

    await controller.getCapacity(ctx);

    expect(ctx.body).toEqual({ admitted: false, running: 2, maxWorkers: 2, blockedBy: 'global' });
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

  it.each([
    ['a label key with spaces', { labels: { 'bad key': 'x' } }],
    ['a label key with a bad prefix', { labels: { 'Example.com/team': 'x' } }],
    ['a label name over 63 characters', { labels: { ['a'.repeat(64)]: 'x' } }],
    ['a label value with a slash', { labels: { team: 'a/b' } }],
    ['a label value over 63 characters', { labels: { team: 'a'.repeat(64) } }],
    ['the job-name label Kubernetes sets', { labels: { 'batch.kubernetes.io/job-name': 'x' } }],
    ['an env name with a space', { env: { 'MY VAR': 'x' } }],
    ['an env name starting with a digit', { env: { '1VAR': 'x' } }],
    ['the env name "."', { env: { '.': 'x' } }],
    ['the env name ".."', { env: { '..': 'x' } }],
    ['an env name starting with ".."', { env: { '..FOO': 'x' } }],
    ['an image with a space', { image: 'busybox latest' }],
  ])('should reject %s with a 400', async function (_case, extra) {
    const ctx = context({ body: { name: 'a', image: 'busybox', ...extra } });

    await expect(controller.createJob(ctx)).rejects.toBeInstanceOf(BadRequestError);
    expect(jobs.create).not.toHaveBeenCalled();
  });

  it('should accept prefixed label keys, empty label values and dotted env names', async function () {
    jobs.countRunning.mockResolvedValue(0);
    jobs.create.mockResolvedValue({ metadata: { name: 'a' }, status: {} });
    const ctx = context({
      body: {
        name: 'a',
        image: 'ghcr.io/org/img:1.0@sha256:abc',
        labels: { 'forge.example.com/ticket': 'FAC-1', team: '' },
        env: { 'my.var-1': 'x', _UNDER: 'y' },
      },
    });

    await controller.createJob(ctx);
    expect(ctx.status).toBe(HttpStatusCodes.CREATED);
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

// The real repository and the agent chart's template: what the route sends to Kubernetes.
describe("K8sController with the agent chart's template", function () {
  const REQUEST_TIMEOUT_MS: number = 10_000;
  const createNamespacedJob = vi.fn();
  const jobs = new JobsRepository(
    { createNamespacedJob, listNamespacedJob: () => ({ items: [] }) } as unknown as BatchV1Api,
    'grey-mother',
    'runner-controller',
    'forge',
    REQUEST_TIMEOUT_MS,
    (values) => loadJobTemplate(join(__dirname, '../fixtures/agent-job-template.yaml'), values),
  );
  const controller = new K8sController(
    jobs,
    {} as PodsRepository,
    new CapacityGate(jobs, { maxWorkers: 2, retryIntervalMs: 15_000 }),
    3600,
    () => 'test-model',
  );

  beforeEach(function () {
    createNamespacedJob.mockReset();
    createNamespacedJob.mockImplementation(({ body }: { body: V1Job }) => body);
  });

  it('should create a Job with every placeholder filled and no added container', async function () {
    const ctx = context({ body: { name: 'run-1', agentType: 'plan' } });

    await controller.createJob(ctx);

    const [[{ body }]] = createNamespacedJob.mock.calls as [[{ body: V1Job }]];
    const agent = body.spec?.template.spec?.containers ?? [];

    expect(ctx.status).toBe(HttpStatusCodes.CREATED);
    expect(JSON.stringify(body)).not.toMatch(/__[A-Z_]+__/);
    expect(body.metadata).toMatchObject({
      name: 'run-1',
      labels: { 'run-id': 'run-1', 'agent-type': 'plan' },
      annotations: { 'ticket-id': '' },
    });
    expect(agent.map(({ name }) => name)).toEqual(['agent']);
    expect(agent[0].env).toContainEqual({ name: 'LLM_MODEL', value: 'test-model' });
    expect(agent[0].env).toContainEqual({ name: 'RUN_CODE', value: '' });
    expect(agent[0].env).toContainEqual({ name: 'MCP_CODE', value: '' });
  });

  it('should answer 400 when the request leaves out the agent type', async function () {
    await expect(controller.createJob(context({ body: { name: 'run-1' } }))).rejects.toMatchObject({
      statusCode: HttpStatusCodes.BAD_REQUEST,
      message: expect.stringContaining('Cannot fill __AGENT_TYPE__') as string,
    });
    expect(createNamespacedJob).not.toHaveBeenCalled();
  });
});
