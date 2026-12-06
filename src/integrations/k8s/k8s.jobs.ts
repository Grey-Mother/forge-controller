import { BatchV1Api, V1Job } from '@kubernetes/client-node';
import { isJobRunning, LabelKeys, labelKeys, selectorFor } from './k8s.labels';
import { ConflictError } from '../../helpers/errors';
import { hasStatus } from './k8s.errors';
import HttpStatusCodes from 'http-status-codes';

export interface WorkerJobSpec {
  name: string;
  image: string;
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
  ) {
    this.labels = labelKeys(labelPrefix);
  }

  /**
   * Builds a worker Job: one pod, never retried by Kubernetes (retries belong to the orchestrator),
   * no Kubernetes access from inside the pod, and removed by Kubernetes after its TTL.
   */
  buildWorkerJob(spec: WorkerJobSpec): V1Job {
    const labels: Record<string, string> = {
      ...spec.labels,
      [this.labels.MANAGED_BY]: this.managedBy,
    };

    return {
      apiVersion: 'batch/v1',
      kind: 'Job',
      metadata: { name: spec.name, namespace: this.namespace, labels },
      spec: {
        backoffLimit: 0,
        ttlSecondsAfterFinished: spec.ttlSecondsAfterFinished,
        ...(spec.activeDeadlineSeconds !== undefined && {
          activeDeadlineSeconds: spec.activeDeadlineSeconds,
        }),
        template: {
          metadata: { labels },
          spec: {
            restartPolicy: 'Never',
            automountServiceAccountToken: false,
            containers: [
              {
                name: 'worker',
                image: spec.image,
                ...(spec.command && { command: spec.command }),
                ...(spec.args && { args: spec.args }),
                ...(spec.env && {
                  env: Object.entries(spec.env).map(([name, value]) => ({ name, value })),
                }),
              },
            ],
          },
        },
      },
    };
  }

  // The Job name comes from the run, so creating the same run twice is a 409, not a second worker.
  async create(job: V1Job): Promise<V1Job> {
    try {
      return await this.batchApi.createNamespacedJob({ namespace: this.namespace, body: job });
    } catch (err) {
      if (hasStatus(err, HttpStatusCodes.CONFLICT))
        throw new ConflictError(`Job '${job.metadata?.name}' already exists`);

      throw err;
    }
  }

  async get(name: string): Promise<V1Job | undefined> {
    try {
      return await this.batchApi.readNamespacedJob({ name, namespace: this.namespace });
    } catch (err) {
      if (hasStatus(err, HttpStatusCodes.NOT_FOUND)) return undefined;

      throw err;
    }
  }

  async list(labelSelector?: string): Promise<V1Job[]> {
    const { items } = await this.batchApi.listNamespacedJob({
      namespace: this.namespace,
      ...(labelSelector && { labelSelector }),
    });

    return items;
  }

  // Background propagation: the Job goes now, Kubernetes removes its pods right after.
  async delete(name: string): Promise<boolean> {
    try {
      await this.batchApi.deleteNamespacedJob({
        name,
        namespace: this.namespace,
        propagationPolicy: 'Background',
      });

      return true;
    } catch (err) {
      if (hasStatus(err, HttpStatusCodes.NOT_FOUND)) return false;

      throw err;
    }
  }

  async listManaged(): Promise<V1Job[]> {
    return this.list(selectorFor({ [this.labels.MANAGED_BY]: this.managedBy }));
  }

  // The capacity check: running worker Jobs, compared against max_workers by the caller.
  async countRunning(): Promise<number> {
    const jobs: V1Job[] = await this.listManaged();

    return jobs.filter(isJobRunning).length;
  }
}
