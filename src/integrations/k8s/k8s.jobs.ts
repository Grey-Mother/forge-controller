import {
  V1Container,
  BatchV1Api,
  V1JobList,
  V1PodSpec,
  V1EnvVar,
  V1Job,
} from '@kubernetes/client-node';
import { isJobRunning, LabelKeys, labelKeys, selectorFor } from './k8s.labels';
import type { WorkerRun } from '../../runner/runner.types';
import { ConflictError } from '../../helpers/errors';
import { hasStatus, isInputRejection } from './k8s.errors';
import { withTimeout } from '../../helpers/timeout';
import { WorkerJob } from '../../helpers/constants';
import { TemplateValues } from './k8s.template';
import HttpStatusCodes from 'http-status-codes';

const WORKER_CONTAINER: string = 'worker';

export interface WorkerJobSpec {
  name: string;
  // The run's values for the template's placeholders. Without them the template is used as it is.
  template?: TemplateValues;
  // Optional, so a run can keep the template's worker image.
  image?: string;
  command?: string[];
  args?: string[];
  env?: Record<string, string>;
  labels?: Record<string, string>;
  ttlSecondsAfterFinished: number;
  activeDeadlineSeconds?: number;
}

export class JobsRepository {
  readonly labels: LabelKeys;

  constructor(
    private readonly batchApi: BatchV1Api,
    private readonly namespace: string,
    private readonly managedBy: string,
    labelPrefix: string,
    // NOTE: bounds create, get, list and delete, which the Kafka path waits on.
    private readonly requestTimeoutMs: number,
    // Called for every Job, so a ConfigMap edit applies to the next run. Must return a batch/v1
    // Job with spec.template.spec (loadJobTemplate checks it) and throw when it cannot. Given a
    // run's values, it returns the template with its placeholders filled in.
    private readonly readTemplate: (values?: TemplateValues) => V1Job,
  ) {
    this.labels = labelKeys(labelPrefix);
  }

  /**
   * Builds a worker Job on top of the template (resources, scheduling, volumes, sidecars...).
   * The run fills the template's placeholders (spec.template) and sets the name and labels. It can
   * also set the 'worker' container's image/command/args/env, each only when given; a run that
   * gives none of them leaves the template's containers as they are. The code
   * always enforces one pod, never retried by Kubernetes (retries belong to the orchestrator), no
   * Kubernetes access from inside the pod, and removal by Kubernetes after its TTL.
   * The template is read fresh each time; if it cannot be read the build throws and no Job is made.
   */
  buildWorkerJob(spec: WorkerJobSpec): V1Job {
    // Fresh per call; nothing below mutates it, every level is copied.
    const base: V1Job = this.readTemplate(spec.template);
    // Dropped from the template: Kubernetes generates the selector from the Job's uid, and a
    // hand-written one could match (and adopt) another Job's pods.
    const { selector: _selector, manualSelector: _manualSelector, ...baseSpec } = base.spec!;
    const podTemplate = base.spec!.template;
    const podSpec: V1PodSpec = podTemplate.spec!;
    const jobLabels: Record<string, string> = {
      ...base.metadata?.labels,
      ...spec.labels,
      [this.labels.MANAGED_BY]: this.managedBy,
    };
    const podLabels: Record<string, string> = {
      ...podTemplate.metadata?.labels,
      ...spec.labels,
      [this.labels.MANAGED_BY]: this.managedBy,
    };

    return {
      apiVersion: 'batch/v1',
      kind: 'Job',
      metadata: {
        ...(base.metadata?.annotations && { annotations: base.metadata.annotations }),
        name: spec.name,
        namespace: this.namespace,
        labels: jobLabels,
      },
      spec: {
        ...baseSpec,
        // One pod per Job: the running-Job count is the capacity check, so a Job must be one worker.
        parallelism: 1,
        completions: 1,
        // A suspended Job never starts a pod but still counts as running, holding a slot forever.
        suspend: false,
        // Never retried by Kubernetes: retries belong to the orchestrator.
        backoffLimit: 0,
        ttlSecondsAfterFinished: spec.ttlSecondsAfterFinished,
        ...(spec.activeDeadlineSeconds !== undefined && {
          activeDeadlineSeconds: spec.activeDeadlineSeconds,
        }),
        template: {
          metadata: { ...podTemplate.metadata, labels: podLabels },
          spec: {
            ...podSpec,
            restartPolicy: 'Never',
            automountServiceAccountToken: false,
            containers: this.withWorker(podSpec.containers ?? [], spec),
          },
        },
      },
    };
  }

  // Fills the template's 'worker' container (or adds one); other containers are kept as they are.
  private withWorker(containers: V1Container[], spec: WorkerJobSpec): V1Container[] {
    const template: V1Container | undefined = containers.find((c) => c.name === WORKER_CONTAINER);
    const setsWorker: boolean = Boolean(
      spec.image || spec.command || spec.args || Object.keys(spec.env ?? {}).length,
    );

    // A template that describes the whole pod, as the agent's does (a 'prepare' and an 'agent'
    // container), gets its run values through the placeholders and needs no 'worker' container.
    if (!setsWorker) return [...containers];

    // A container cannot be added without an image; Kubernetes would reject the Job.
    if (!template && !spec.image)
      throw new Error(
        `The worker Job template has no '${WORKER_CONTAINER}' container, so a run that sets its command, args or env must also set its image`,
      );

    const runEnv: V1EnvVar[] = Object.entries(spec.env ?? {}).map(([name, value]) => ({
      name,
      value,
    }));
    // The run's values win over the template's for the same name.
    const env: V1EnvVar[] = [
      ...(template?.env ?? []).filter(({ name }) => !(spec.env && Object.hasOwn(spec.env, name))),
      ...runEnv,
    ];
    const worker: V1Container = {
      ...template,
      name: WORKER_CONTAINER,
      ...(spec.image && { image: spec.image }),
      ...(spec.command && { command: spec.command }),
      ...(spec.args && { args: spec.args }),
      ...(env.length && { env }),
    };

    // NOTE: the image is optional for the run, so the template must give one when the run does not.
    if (!worker.image)
      throw new Error(
        `Worker Job '${spec.name}' has no image: give one in the run or in the template's '${WORKER_CONTAINER}' container`,
      );

    return template
      ? containers.map((c) => (c === template ? worker : c))
      : [...containers, worker];
  }

  // The Job name comes from the run, so creating the same run twice is a 409, not a second worker.
  async create(job: V1Job): Promise<V1Job> {
    try {
      const request: Promise<V1Job> = this.batchApi.createNamespacedJob({
        namespace: this.namespace,
        body: job,
      });

      const created: V1Job = await withTimeout(request, this.requestTimeoutMs);

      return created;
    } catch (err) {
      if (hasStatus(err, HttpStatusCodes.CONFLICT))
        throw new ConflictError(`Job '${job.metadata?.name}' already exists`);

      // The run's own fields are validated before this (createJobSchema, and the template's
      // rules for its placeholders), so a rejected Job is the template's fault: a server error
      // (500, logged), not the caller's 400.
      if (isInputRejection(err))
        throw new Error(
          `Kubernetes rejected worker Job '${job.metadata?.name}'; check the worker Job template`,
          { cause: err },
        );

      throw err;
    }
  }

  async get(name: string): Promise<V1Job | undefined> {
    try {
      const request: Promise<V1Job> = this.batchApi.readNamespacedJob({
        name,
        namespace: this.namespace,
      });

      const found: V1Job = await withTimeout(request, this.requestTimeoutMs);

      return found;
    } catch (err) {
      if (hasStatus(err, HttpStatusCodes.NOT_FOUND)) return undefined;

      throw err;
    }
  }

  async list(labelSelector?: string): Promise<V1Job[]> {
    const request: Promise<V1JobList> = this.batchApi.listNamespacedJob({
      namespace: this.namespace,
      ...(labelSelector && { labelSelector }),
    });

    const { items }: V1JobList = await withTimeout(request, this.requestTimeoutMs);

    return items;
  }

  // NOTE: foreground keeps the Job, terminating, until its pod is gone; resolves once the delete is accepted.
  async delete(name: string): Promise<boolean> {
    try {
      const request: Promise<unknown> = this.batchApi.deleteNamespacedJob({
        name,
        namespace: this.namespace,
        propagationPolicy: 'Foreground',
      });

      await withTimeout(request, this.requestTimeoutMs);

      return true;
    } catch (err) {
      if (hasStatus(err, HttpStatusCodes.NOT_FOUND)) return false;

      throw err;
    }
  }

  async listManaged(): Promise<V1Job[]> {
    return this.list(selectorFor({ [this.labels.MANAGED_BY]: this.managedBy }));
  }

  // NOTE: always both labels, so a Job the controller did not create is never matched.
  async listByRun(runId: string): Promise<V1Job[]> {
    const selector: string = selectorFor({
      [this.labels.MANAGED_BY]: this.managedBy,
      [this.labels.RUN_ID]: runId.toLowerCase(),
    });

    const jobs: V1Job[] = await this.list(selector);

    return jobs;
  }

  // NOTE: always both labels, as in listByRun.
  async listByTicket(ticketId: string): Promise<V1Job[]> {
    const selector: string = selectorFor({
      [this.labels.MANAGED_BY]: this.managedBy,
      [this.labels.TICKET_ID]: ticketId.toLowerCase(),
    });

    const jobs: V1Job[] = await this.list(selector);

    return jobs;
  }

  // NOTE: a Job already gone (404) counts as deleted; the first other error stops and is thrown.
  async deleteRunning(runId: string): Promise<string[]> {
    const jobs: V1Job[] = await this.listByRun(runId);
    const running: V1Job[] = jobs.filter(isJobRunning);
    const names: string[] = running.map((job: V1Job): string => job.metadata!.name!);

    for (const name of names) await this.delete(name);

    return names;
  }

  // NOTE: a Job made by a debug route may carry an id forge does not know as a run; it is left out.
  async listRuns(): Promise<WorkerRun[]> {
    const jobs: V1Job[] = await this.listManaged();
    const runs: WorkerRun[] = jobs.flatMap((job: V1Job): WorkerRun[] => {
      const runId: string | undefined = job.metadata?.labels?.[this.labels.RUN_ID];

      if (!runId || !WorkerJob.UUID_PATTERN.test(runId)) return [];

      const running: boolean = isJobRunning(job);

      return [{ runId, running }];
    });

    return runs;
  }

  // The capacity check: running worker Jobs, compared against max_workers by the caller.
  async countRunning(): Promise<number> {
    const jobs: V1Job[] = await this.listManaged();

    return jobs.filter(isJobRunning).length;
  }
}
