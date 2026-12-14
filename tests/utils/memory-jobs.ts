import { LabelKeys, labelKeys } from '../../src/integrations/k8s/k8s.labels';
import { WorkerJobSpec } from '../../src/integrations/k8s/k8s.jobs';
import { ConflictError } from '../../src/helpers/errors';
import { V1Job } from '@kubernetes/client-node';
import { Mock, vi } from 'vitest';

export interface MemoryJobs {
  store: Map<string, V1Job>;
  labels: LabelKeys;
  buildWorkerJob: Mock<(spec: WorkerJobSpec) => V1Job>;
  create: Mock<(job: V1Job) => Promise<V1Job>>;
  get: Mock<(name: string) => Promise<V1Job | undefined>>;
}

// NOTE: create checks and inserts with no await between, as the API server's AlreadyExists does.
export function memoryJobs(labelPrefix: string): MemoryJobs {
  const store: Map<string, V1Job> = new Map();
  const jobs: MemoryJobs = {
    store,
    labels: labelKeys(labelPrefix),
    buildWorkerJob: vi.fn(({ name, labels }: WorkerJobSpec): V1Job => {
      const job: V1Job = { metadata: { name, labels } };

      return job;
    }),
    create: vi.fn(async (job: V1Job): Promise<V1Job> => {
      const name: string = job.metadata?.name ?? '';

      if (store.has(name)) throw new ConflictError(`Job '${name}' already exists`);

      store.set(name, job);

      return job;
    }),
    get: vi.fn(async (name: string): Promise<V1Job | undefined> => {
      const job: V1Job | undefined = store.get(name);

      return job;
    }),
  };

  return jobs;
}
