import { isJobRunning, LabelKeys, labelKeys } from '../../src/integrations/k8s/k8s.labels';
import { WorkerJobSpec } from '../../src/integrations/k8s/k8s.jobs';
import { ConflictError } from '../../src/helpers/errors';
import { V1Job } from '@kubernetes/client-node';
import { randomUUID } from 'crypto';
import { Mock, vi } from 'vitest';

const MANAGED_BY: string = 'runner-controller';

export interface MemoryJobs {
  store: Map<string, V1Job>;
  labels: LabelKeys;
  buildWorkerJob: Mock<(spec: WorkerJobSpec) => V1Job>;
  create: Mock<(job: V1Job) => Promise<V1Job>>;
  get: Mock<(name: string) => Promise<V1Job | undefined>>;
  listByTicket: Mock<(ticketId: string) => Promise<V1Job[]>>;
  countRunning: Mock<() => Promise<number>>;
  delete: Mock<(name: string) => Promise<boolean>>;
  deleteRunning: Mock<(runId: string) => Promise<string[]>>;
  // NOTE: the pods of the deleted Jobs have exited, so Kubernetes removes those Jobs.
  podsExit: () => void;
}

export interface MemoryJobsOptions {
  // NOTE: true keeps a deleted Job, terminating, until podsExit(), as foreground deletion does.
  slowPods?: boolean;
}

type Lookups = Pick<MemoryJobs, 'get' | 'listByTicket' | 'countRunning'>;
type Deletes = Pick<MemoryJobs, 'delete' | 'deleteRunning' | 'podsExit'>;

function hasLabel(job: V1Job, key: string, value: string): boolean {
  const matched: boolean = job.metadata?.labels?.[key] === value;

  return matched;
}

function lookups(store: Map<string, V1Job>, keys: LabelKeys): Lookups {
  const found: Lookups = {
    get: vi.fn(async (name: string): Promise<V1Job | undefined> => {
      const job: V1Job | undefined = store.get(name);

      return job;
    }),
    listByTicket: vi.fn(async (ticketId: string): Promise<V1Job[]> => {
      const id: string = ticketId.toLowerCase();
      const jobs: V1Job[] = [...store.values()].filter(
        (job: V1Job): boolean =>
          hasLabel(job, keys.MANAGED_BY, MANAGED_BY) && hasLabel(job, keys.TICKET_ID, id),
      );

      return jobs;
    }),
    countRunning: vi.fn(async (): Promise<number> => {
      const running: V1Job[] = [...store.values()].filter(isJobRunning);

      const count: number = running.length;

      return count;
    }),
  };

  return found;
}

function remove(store: Map<string, V1Job>, name: string, slowPods: boolean): boolean {
  const job: V1Job | undefined = store.get(name);

  if (!job) return false;

  store.set(name, { ...job, metadata: { ...job.metadata, deletionTimestamp: new Date() } });

  if (!slowPods) store.delete(name);

  return true;
}

function deletes(store: Map<string, V1Job>, keys: LabelKeys, slowPods: boolean): Deletes {
  const found: Deletes = {
    delete: vi.fn(async (name: string): Promise<boolean> => {
      const removed: boolean = remove(store, name, slowPods);

      return removed;
    }),
    deleteRunning: vi.fn(async (runId: string): Promise<string[]> => {
      const id: string = runId.toLowerCase();
      const names: string[] = [...store.entries()]
        .filter(
          ([, job]: [string, V1Job]): boolean =>
            hasLabel(job, keys.RUN_ID, id) && isJobRunning(job),
        )
        .map(([name]: [string, V1Job]): string => name);

      for (const name of names) remove(store, name, slowPods);

      return names;
    }),
    podsExit: (): void => {
      for (const [name, job] of store) if (job.metadata?.deletionTimestamp) store.delete(name);
    },
  };

  return found;
}

// NOTE: create checks and inserts with no await between, as the API server's AlreadyExists does.
export function memoryJobs(
  labelPrefix: string,
  { slowPods = false }: MemoryJobsOptions = {},
): MemoryJobs {
  const store: Map<string, V1Job> = new Map();
  const keys: LabelKeys = labelKeys(labelPrefix);
  const jobs: MemoryJobs = {
    store,
    labels: keys,
    buildWorkerJob: vi.fn(({ name, labels }: WorkerJobSpec): V1Job => {
      const allLabels: Record<string, string> = { ...labels, [keys.MANAGED_BY]: MANAGED_BY };
      const job: V1Job = { metadata: { name, labels: allLabels } };

      return job;
    }),
    create: vi.fn(async (job: V1Job): Promise<V1Job> => {
      const name: string = job.metadata?.name ?? '';
      const uid: string = randomUUID();

      if (store.has(name)) throw new ConflictError(`Job '${name}' already exists`);

      store.set(name, { ...job, metadata: { ...job.metadata, uid } });

      return job;
    }),
    ...lookups(store, keys),
    ...deletes(store, keys, slowPods),
  };

  return jobs;
}
