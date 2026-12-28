// Types ctx.request.body; the middleware itself is mounted in app.ts.
import type {} from 'koa-bodyparser';
import {
  createJobSchema,
  listQuerySchema,
  podNameSchema,
  resourceNameSchema,
  toJobSummary,
  toPodSummary,
} from './k8s.types';
import { JobsRepository, WorkerJobSpec } from '../../integrations/k8s/k8s.jobs';
import { PodsRepository } from '../../integrations/k8s/k8s.pods';
import { isJobRunning } from '../../integrations/k8s/k8s.labels';
import { TemplateValueError, TemplateValues } from '../../integrations/k8s/k8s.template';
import { BadRequestError, NotFoundError, TooManyRequestsError } from '../../helpers/errors';
import { CapacityDecision, CapacityGate } from '../../runner/capacity';
import { parseInput } from '../../helpers/validation';
import { Common } from '../../helpers/constants';
import { V1Job, V1Pod } from '@kubernetes/client-node';
import HttpStatusCodes from 'http-status-codes';
import { Context } from 'koa';

// The request field behind each template value, for the 400 that says which one to fix.
const REQUEST_FIELDS: Record<keyof TemplateValues, string> = {
  runId: 'name',
  agentType: 'agentType',
  model: 'model',
  ticketId: 'ticketId',
  githubOrg: 'githubOrg',
  // NOTE: the codes are not request fields; createJob always fills them empty, so they cannot fail.
  runCode: 'runCode',
  mcpCode: 'mcpCode',
};

/**
 * Debug access to the controller's namespace. Responses are trimmed summaries, not the raw
 * objects, so nothing from a pod spec (env values, tokens) is echoed back.
 */
export class K8sController {
  constructor(
    private readonly jobs: JobsRepository,
    private readonly pods: PodsRepository,
    private readonly capacity: CapacityGate,
    private readonly jobTtlSeconds: number,
    // The model for a Job whose request names none; read for every Job, like the template.
    private readonly defaultModel: () => string,
  ) {}

  async listJobs(ctx: Context): Promise<void> {
    const { labelSelector } = parseInput(listQuerySchema, ctx.query);
    const jobs: V1Job[] = await this.jobs.list(labelSelector);

    ctx.body = jobs.map((job) => toJobSummary(job, isJobRunning(job)));
    ctx.status = HttpStatusCodes.OK;
  }

  async countRunningJobs(ctx: Context): Promise<void> {
    ctx.body = { running: await this.jobs.countRunning() };
    ctx.status = HttpStatusCodes.OK;
  }

  async getCapacity(ctx: Context): Promise<void> {
    ctx.body = await this.capacity.check();
    ctx.status = HttpStatusCodes.OK;
  }

  async getJob(ctx: Context): Promise<void> {
    const name: string = parseInput(resourceNameSchema, ctx.params.name);
    const job: V1Job | undefined = await this.jobs.get(name);

    if (job === undefined) throw new NotFoundError(`Job '${name}' does not exist`);

    ctx.body = toJobSummary(job, isJobRunning(job));
    ctx.status = HttpStatusCodes.OK;
  }

  async createJob(ctx: Context): Promise<void> {
    const { agentType, model, ticketId, githubOrg, ...input } = parseInput(
      createJobSchema,
      ctx.request.body,
    );
    const template: TemplateValues = {
      // The agent's contract: the run id is the Job's name.
      runId: input.name,
      agentType: agentType ?? '',
      model: model ?? this.defaultModel(),
      ticketId: ticketId ?? '',
      githubOrg: githubOrg ?? '',
      runCode: Common.EMPTY_STRING,
      mcpCode: Common.EMPTY_STRING,
    };
    // Built before the capacity check, so a request that can never work is a 400, not a 429.
    const body: V1Job = this.buildJob({
      ...input,
      template,
      ttlSecondsAfterFinished: this.jobTtlSeconds,
    });
    const decision: CapacityDecision = await this.capacity.check();

    setCapacityHeaders(ctx, decision);

    // Same rule as the admission loop: never create a Job that cannot run right away.
    if (!decision.admitted) {
      ctx.set('Retry-After', String(Math.ceil(this.capacity.retryIntervalMs / 1000)));

      throw new TooManyRequestsError(
        `No capacity: ${decision.running} of ${decision.maxWorkers} workers running`,
      );
    }

    const job: V1Job = await this.jobs.create(body);

    ctx.body = toJobSummary(job, isJobRunning(job));
    ctx.status = HttpStatusCodes.CREATED;
  }

  // A value the template's placeholder does not allow is the caller's to fix (400). Anything else
  // that stops the build is the template's fault and stays a 500.
  private buildJob(spec: WorkerJobSpec): V1Job {
    try {
      return this.jobs.buildWorkerJob(spec);
    } catch (err) {
      if (err instanceof TemplateValueError)
        throw new BadRequestError(`${err.message} (the request's '${REQUEST_FIELDS[err.value]}')`);

      throw err;
    }
  }

  async deleteJob(ctx: Context): Promise<void> {
    const name: string = parseInput(resourceNameSchema, ctx.params.name);

    if (!(await this.jobs.delete(name))) throw new NotFoundError(`Job '${name}' does not exist`);

    ctx.status = HttpStatusCodes.NO_CONTENT;
  }

  async listJobPods(ctx: Context): Promise<void> {
    const name: string = parseInput(resourceNameSchema, ctx.params.name);
    const pods: V1Pod[] = await this.pods.listForJob(name);

    ctx.body = pods.map(toPodSummary);
    ctx.status = HttpStatusCodes.OK;
  }

  async listPods(ctx: Context): Promise<void> {
    const { labelSelector } = parseInput(listQuerySchema, ctx.query);
    const pods: V1Pod[] = await this.pods.list(labelSelector);

    ctx.body = pods.map(toPodSummary);
    ctx.status = HttpStatusCodes.OK;
  }

  async getPod(ctx: Context): Promise<void> {
    const name: string = parseInput(podNameSchema, ctx.params.name);
    const pod: V1Pod | undefined = await this.pods.get(name);

    if (pod === undefined) throw new NotFoundError(`Pod '${name}' does not exist`);

    ctx.body = toPodSummary(pod);
    ctx.status = HttpStatusCodes.OK;
  }
}

/*
  The worker cap as rate-limit headers, on the 201 and the 429 alike, so a client sees how close it
  is before it is refused. There is no X-RateLimit-Reset: max_workers caps concurrent Jobs, not
  requests per window, so no time resets it; the 429's Retry-After says when to try again.
 */
function setCapacityHeaders(ctx: Context, { running, maxWorkers }: CapacityDecision): void {
  ctx.set('X-RateLimit-Limit', String(maxWorkers));
  ctx.set('X-RateLimit-Remaining', String(Math.max(0, maxWorkers - running)));
}
