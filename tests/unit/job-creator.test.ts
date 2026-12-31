import {
  JobCreatorConfig,
  StationJobRequest,
  StationJobResult,
} from '../../src/runner/runner.types';
import { loadJobTemplate, TemplateValueError } from '../../src/integrations/k8s/k8s.template';
import { StationRequested } from '../../src/runner/station.message';
import { LabelKeys, labelKeys } from '../../src/integrations/k8s/k8s.labels';
import { ApiException, BatchV1Api, V1EnvVar, V1Job } from '@kubernetes/client-node';
import { JobsRepository } from '../../src/integrations/k8s/k8s.jobs';
import { JobCreator } from '../../src/runner/job-creator';
import { BadRequestError, ConflictError } from '../../src/helpers/errors';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'fs';
import { jobName } from '../../src/runner/job-name';
import { logger } from '../../src/helpers/logger';
import HttpStatusCodes from 'http-status-codes';
import { randomUUID } from 'crypto';
import { Mock, vi } from 'vitest';
import { tmpdir } from 'os';
import { join } from 'path';

// NOTE: logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
vi.mock('../../src/helpers/logger', () => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

const TTL_SECONDS: number = 3600;
const DEADLINE_SECONDS: number = 7200;
const MODEL: string = 'claude-opus-5-5';
const LABEL_PREFIX: string = 'forge';
// NOTE: the agent's own template, so the runner is tested against the Job it really builds.
const AGENT_TEMPLATE: string = join(__dirname, '../fixtures/agent-job-template.yaml');

function config(model: string = MODEL): JobCreatorConfig {
  const creatorConfig: JobCreatorConfig = {
    ttlSecondsAfterFinished: TTL_SECONDS,
    activeDeadlineSeconds: DEADLINE_SECONDS,
    defaultModel: () => model,
  };

  return creatorConfig;
}

function envValue(env: V1EnvVar[] | undefined, name: string): string | undefined {
  const value: string | undefined = env?.find((entry) => entry.name === name)?.value;

  return value;
}

interface JobsMock {
  labels: LabelKeys;
  buildWorkerJob: Mock<(spec: { name: string }) => V1Job>;
  create: Mock<(job: V1Job) => Promise<V1Job>>;
  get: Mock<(name: string) => Promise<V1Job | undefined>>;
}

function mockJobs(): JobsMock {
  const jobs: JobsMock = {
    labels: labelKeys(LABEL_PREFIX),
    buildWorkerJob: vi.fn((spec: { name: string }): V1Job => ({ metadata: { name: spec.name } })),
    create: vi.fn(async (job: V1Job): Promise<V1Job> => job),
    get: vi.fn(async (): Promise<V1Job | undefined> => undefined),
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
  let message: StationRequested;
  let request: StationJobRequest;
  let runId: string;
  let ticketId: string;

  beforeEach(function () {
    jobs = mockJobs();
    creator = new JobCreator(jobs, config());
    runId = randomUUID();
    ticketId = randomUUID();
    message = {
      run_id: runId,
      ticket_id: ticketId,
      ticket_key: 'FAC-123',
      station: 'build',
      agent_type: 'code',
      attempt: 2,
      repositories: ['grey-mother/forge'],
      organization: 'grey-mother',
    };
    request = { runId, ticket: 'FAC-123', station: 'build', attempt: 2 };
  });

  it('should build the worker Job from the run and create it', async function () {
    const name: string = jobName(request);
    const result: StationJobResult = await creator.createForStation(message);

    expect(result).toEqual({ name, created: true });
    expect(jobs.buildWorkerJob).toHaveBeenCalledWith({
      name,
      template: {
        runId,
        agentType: 'code',
        model: MODEL,
        ticketId,
        githubOrg: 'grey-mother',
        runCode: '',
        mcpCode: '',
      },
      labels: { 'forge/run-id': runId, 'forge/ticket-id': ticketId },
      ttlSecondsAfterFinished: TTL_SECONDS,
      activeDeadlineSeconds: DEADLINE_SECONDS,
    });

    expect(jobs.create).toHaveBeenCalledWith({ metadata: { name } });
  });

  it("should fill the template with the message's organization, in lower case", async function () {
    await creator.createForStation({ ...message, organization: 'Grey-Mother' });

    expect(jobs.buildWorkerJob).toHaveBeenCalledWith(
      expect.objectContaining({
        template: {
          runId,
          agentType: 'code',
          model: MODEL,
          ticketId,
          githubOrg: 'grey-mother',
          runCode: '',
          mcpCode: '',
        },
      }),
    );
  });

  it('should count an existing Job as created, so a redelivery starts no second worker', async function () {
    const name: string = jobName(request);
    const conflict: ConflictError = new ConflictError(`Job '${name}' already exists`);

    jobs.create.mockResolvedValueOnce({ metadata: { name } }).mockRejectedValueOnce(conflict);
    jobs.get.mockResolvedValue({ metadata: { name, labels: { 'forge/run-id': runId } } });

    const first: StationJobResult = await creator.createForStation(message);
    const second: StationJobResult = await creator.createForStation({ ...message });

    expect(first).toEqual({ name, created: true });
    expect(second).toEqual({ name, created: false });
    expect(jobs.create).toHaveBeenCalledTimes(2);
  });

  it('should give the same Job to the same run id in another case', async function () {
    const upper: StationRequested = { ...message, run_id: runId.toUpperCase() };
    const result: StationJobResult = await creator.createForStation(upper);

    expect(result.name).toBe(jobName(request));
    expect(jobs.buildWorkerJob.mock.calls[0][0]).toMatchObject({
      template: { runId },
      labels: { 'forge/run-id': runId },
    });
  });

  it.each([
    { label: 'not a UUID', runId: 'run:42/retry' },
    { label: 'too long for a label', runId: `${randomUUID()}-${randomUUID()}` },
  ])('should reject a run id that is $label before building', async function ({ runId: bad }) {
    const result: Promise<StationJobResult> = creator.createForStation({ ...message, run_id: bad });

    await expect(result).rejects.toBeInstanceOf(BadRequestError);
    expect(jobs.buildWorkerJob).not.toHaveBeenCalled();
  });

  it('should label the Job with the ticket id in lower case', async function () {
    const upperTicketId: string = ticketId.toUpperCase();
    const name: string = jobName(request);
    const result: StationJobResult = await creator.createForStation({
      ...message,
      ticket_id: upperTicketId,
    });

    expect(result).toEqual({ name, created: true });
    expect(jobs.buildWorkerJob.mock.calls[0][0]).toMatchObject({
      labels: { 'forge/run-id': runId, 'forge/ticket-id': ticketId },
    });
  });

  it('should reject a ticket id that is not a UUID, and create nothing', async function () {
    const result: Promise<StationJobResult> = creator.createForStation({
      ...message,
      ticket_id: 'GM-42',
    });

    await expect(result).rejects.toThrow(new BadRequestError("Ticket id 'GM-42' is not a UUID"));
    expect(jobs.buildWorkerJob).not.toHaveBeenCalled();
    expect(jobs.create).not.toHaveBeenCalled();
  });

  it.each([
    { label: 'gone', existing: (): V1Job | undefined => undefined },
    {
      label: 'being deleted',
      existing: (id: string): V1Job => ({
        metadata: { deletionTimestamp: new Date(), labels: { 'forge/run-id': id } },
      }),
    },
    {
      label: 'of another run',
      existing: (): V1Job => ({ metadata: { labels: { 'forge/run-id': randomUUID() } } }),
    },
  ])('should throw on 409 when the existing Job is $label', async function ({ existing }) {
    const name: string = jobName(request);

    jobs.create.mockRejectedValue(new ConflictError(`Job '${name}' already exists`));
    jobs.get.mockResolvedValue(existing(runId));

    const result: Promise<StationJobResult> = creator.createForStation(message);

    await expect(result).rejects.toBeInstanceOf(ConflictError);
    expect(jobs.get).toHaveBeenCalledWith(name);
  });

  it.each([
    { label: 'a server error', error: apiError(HttpStatusCodes.INTERNAL_SERVER_ERROR) },
    { label: 'a rejected template', error: new Error('Kubernetes rejected worker Job') },
  ])('should throw on $label', async function ({ error }) {
    jobs.create.mockRejectedValue(error);

    const result: Promise<StationJobResult> = creator.createForStation(message);

    await expect(result).rejects.toBe(error);
  });

  it('should read the default model for every Job', async function () {
    const defaultModel: Mock<() => string> = vi
      .fn()
      .mockReturnValueOnce('m-1')
      .mockReturnValueOnce('m-2');
    const reading: JobCreator = new JobCreator(jobs, { ...config(), defaultModel });

    await reading.createForStation(message);
    await reading.createForStation(message);

    expect(jobs.buildWorkerJob.mock.calls.map(([spec]) => spec)).toMatchObject([
      { template: { model: 'm-1' } },
      { template: { model: 'm-2' } },
    ]);
  });

  it('should throw without creating when the template cannot be read', async function () {
    const error: Error = new Error('Cannot read the worker Job template');

    jobs.buildWorkerJob.mockImplementation((): V1Job => {
      throw error;
    });

    const result: Promise<StationJobResult> = creator.createForStation(message);

    await expect(result).rejects.toBe(error);
    expect(jobs.create).not.toHaveBeenCalled();
  });

  describe('with the real JobsRepository and the agent template', function () {
    const REQUEST_TIMEOUT_MS: number = 10_000;
    const MCP_CODE: string = 'cd34'.repeat(16);

    let createNamespacedJob: Mock<(args: { body: V1Job }) => Promise<V1Job>>;
    let readNamespacedJob: Mock<(args: { name: string }) => Promise<V1Job>>;
    let repository: JobsRepository;
    let real: JobCreator;

    function repositoryFor(templatePath: string): JobsRepository {
      const batchApi: BatchV1Api = {
        createNamespacedJob,
        readNamespacedJob,
      } as unknown as BatchV1Api;

      const jobsRepository: JobsRepository = new JobsRepository(
        batchApi,
        'grey-mother',
        'runner-controller',
        LABEL_PREFIX,
        REQUEST_TIMEOUT_MS,
        (values) => loadJobTemplate(templatePath, values),
      );

      return jobsRepository;
    }

    beforeEach(function () {
      vi.mocked(logger.info).mockClear();
      createNamespacedJob = vi.fn(async ({ body }: { body: V1Job }): Promise<V1Job> => body);
      readNamespacedJob = vi.fn();
      repository = repositoryFor(AGENT_TEMPLATE);
      real = new JobCreator(repository, config());
    });

    it('should fill the template with the run and keep its containers', async function () {
      const name: string = jobName(request);

      await real.createForStation(message);

      const body: V1Job = createNamespacedJob.mock.calls[0][0].body;
      const pod = body.spec?.template.spec;
      const agentEnv: V1EnvVar[] | undefined = pod?.containers[0].env;
      const prepareEnv: V1EnvVar[] | undefined = pod?.initContainers?.[0].env;

      expect(body.metadata?.name).toBe(name);
      expect(body.spec?.activeDeadlineSeconds).toBe(DEADLINE_SECONDS);
      expect(body.metadata?.labels).toMatchObject({
        'forge/run-id': runId,
        'forge/ticket-id': ticketId,
        'forge/managed-by': 'runner-controller',
        'run-id': runId,
        'agent-type': 'code',
      });
      expect(body.metadata?.annotations).toEqual({ 'ticket-id': ticketId });
      expect(body.spec?.template.metadata?.labels).toEqual(body.metadata?.labels);

      // NOTE: no 'worker' container is added; the agent's own containers run the station.
      expect(pod?.containers.map(({ name: container }) => container)).toEqual(['agent']);
      expect(pod?.initContainers?.map(({ name: container }) => container)).toEqual(['prepare']);
      expect(envValue(agentEnv, 'RUN_ID')).toBe(runId);
      expect(envValue(agentEnv, 'AGENT_TYPE')).toBe('code');
      expect(envValue(agentEnv, 'TICKET_ID')).toBe(ticketId);
      expect(envValue(agentEnv, 'LLM_MODEL')).toBe(MODEL);
      expect(envValue(prepareEnv, 'RUN_ID')).toBe(runId);
      expect(envValue(agentEnv, 'RUN_CODE')).toBe('');
      expect(envValue(agentEnv, 'MCP_CODE')).toBe('');
      expect(JSON.stringify(body)).not.toContain('__');
    });

    it('should give the run code of a plan run to the agent container only, and not log it', async function () {
      const runCode: string = 'ab12'.repeat(16);
      const conflict: ApiException<string> = apiError(HttpStatusCodes.CONFLICT);

      createNamespacedJob.mockRejectedValue(conflict);
      readNamespacedJob.mockResolvedValue({ metadata: { labels: { 'forge/run-id': runId } } });
      await real.createForStation({ ...message, run_code: runCode });

      const body: V1Job = createNamespacedJob.mock.calls[0][0].body;
      const agentEnv: V1EnvVar[] | undefined = body.spec?.template.spec?.containers[0].env;
      const places: number = JSON.stringify(body).split(runCode).length - 1;
      const logged: string = JSON.stringify(vi.mocked(logger.info).mock.calls);

      expect(envValue(agentEnv, 'RUN_CODE')).toBe(runCode);
      expect(places).toBe(1);
      expect(logged).toContain(runId);
      expect(logged).not.toContain(runCode);
    });

    it('should give the MCP code to the agent container only, and not log it on a redelivery', async function () {
      const name: string = jobName(request);
      const conflict: ApiException<string> = apiError(HttpStatusCodes.CONFLICT);

      createNamespacedJob.mockRejectedValue(conflict);
      readNamespacedJob.mockResolvedValue({ metadata: { labels: { 'forge/run-id': runId } } });

      const result: StationJobResult = await real.createForStation({
        ...message,
        mcp_code: MCP_CODE,
      });

      const body: V1Job = createNamespacedJob.mock.calls[0][0].body;
      const agentEnv: V1EnvVar[] | undefined = body.spec?.template.spec?.containers[0].env;
      const places: number = JSON.stringify(body).split(MCP_CODE).length - 1;
      const logged: string = JSON.stringify(vi.mocked(logger.info).mock.calls);

      expect(result).toEqual({ name, created: false });
      expect(envValue(agentEnv, 'MCP_CODE')).toBe(MCP_CODE);
      expect(envValue(agentEnv, 'RUN_CODE')).toBe('');
      expect(places).toBe(1);
      expect(logged).toContain(runId);
      expect(logged).not.toContain(MCP_CODE);
    });

    describe('without a place for the MCP code, as in the chart of today', function () {
      const MCP_CODE_LINE: RegExp = /^.*__MCP_CODE__.*\n/m;

      let directory: string;
      let older: JobCreator;

      beforeEach(function () {
        const template: string = readFileSync(AGENT_TEMPLATE, 'utf8').replace(MCP_CODE_LINE, '');
        const root: string = tmpdir();
        const prefix: string = join(root, 'job-creator-');

        directory = mkdtempSync(prefix);
        const templatePath: string = join(directory, 'job.yaml');
        const olderRepository: JobsRepository = repositoryFor(templatePath);
        const olderConfig: JobCreatorConfig = config();

        writeFileSync(templatePath, template);
        older = new JobCreator(olderRepository, olderConfig);
      });

      afterEach(function () {
        rmSync(directory, { recursive: true });
      });

      it.each([
        { label: 'with a code', codes: { mcp_code: MCP_CODE } },
        { label: 'without a code', codes: {} },
      ])('should create the Job of a message $label', async function ({ codes }) {
        const name: string = jobName(request);
        const result: StationJobResult = await older.createForStation({ ...message, ...codes });
        const body: string = JSON.stringify(createNamespacedJob.mock.calls[0][0].body);

        expect(result).toEqual({ name, created: true });
        expect(body).toContain(runId);
        expect(body).not.toContain('MCP_CODE');
        expect(body).not.toContain(MCP_CODE);
      });
    });

    it('should create nothing when the template cannot be filled', async function () {
      const noModel: JobCreator = new JobCreator(repository, config(''));
      const result: Promise<StationJobResult> = noModel.createForStation(message);

      await expect(result).rejects.toBeInstanceOf(TemplateValueError);
      expect(createNamespacedJob).not.toHaveBeenCalled();
    });

    it('should resolve created false when Kubernetes answers 409', async function () {
      const name: string = jobName(request);
      const conflict: ApiException<string> = apiError(HttpStatusCodes.CONFLICT);

      createNamespacedJob.mockRejectedValue(conflict);
      readNamespacedJob.mockResolvedValue({
        metadata: { name, labels: { 'forge/run-id': runId } },
      });

      const result: StationJobResult = await real.createForStation(message);

      expect(result).toEqual({ name, created: false });
    });
  });
});
