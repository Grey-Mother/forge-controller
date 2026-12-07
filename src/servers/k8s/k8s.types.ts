import { V1Job, V1Pod } from '@kubernetes/client-node';
import { z } from 'zod';

// RFC 1123 label: what Kubernetes accepts for a Job name (the pod name adds a suffix).
const dnsLabel = z
  .string()
  .max(63)
  .regex(/^[a-z0-9]([-a-z0-9]*[a-z0-9])?$/, 'must be a lower-case RFC 1123 label');

export const resourceNameSchema = dnsLabel;

// Pod names are RFC 1123 subdomains (dots allowed, up to 253 characters).
export const podNameSchema = z
  .string()
  .max(253)
  .regex(/^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$/, 'must be a lower-case RFC 1123 subdomain');

export const listQuerySchema = z.object({ labelSelector: z.string().min(1).optional() }).strict();

export const createJobSchema = z
  .object({
    name: dnsLabel,
    image: z.string().min(1),
    // Non-empty: an empty array would replace the template's command/args with nothing.
    command: z.array(z.string()).min(1).optional(),
    args: z.array(z.string()).min(1).optional(),
    env: z.record(z.string(), z.string()).optional(),
    labels: z.record(z.string(), z.string()).optional(),
    activeDeadlineSeconds: z.number().int().positive().optional(),
  })
  .strict();

export type CreateJobInput = z.infer<typeof createJobSchema>;

export interface JobSummary {
  name?: string;
  labels: Record<string, string>;
  created?: Date;
  running: boolean;
  active: number;
  succeeded: number;
  failed: number;
  conditions: { type: string; status: string; reason?: string }[];
}

export interface PodSummary {
  name?: string;
  labels: Record<string, string>;
  created?: Date;
  phase?: string;
  node?: string;
  containers: { name: string; ready: boolean; restarts: number; state?: string }[];
}

export function toJobSummary(job: V1Job, running: boolean): JobSummary {
  return {
    name: job.metadata?.name,
    labels: job.metadata?.labels ?? {},
    created: job.metadata?.creationTimestamp,
    running,
    active: job.status?.active ?? 0,
    succeeded: job.status?.succeeded ?? 0,
    failed: job.status?.failed ?? 0,
    conditions: (job.status?.conditions ?? []).map(({ type, status, reason }) => ({
      type,
      status,
      ...(reason !== undefined && { reason }),
    })),
  };
}

export function toPodSummary(pod: V1Pod): PodSummary {
  return {
    name: pod.metadata?.name,
    labels: pod.metadata?.labels ?? {},
    created: pod.metadata?.creationTimestamp,
    phase: pod.status?.phase,
    node: pod.spec?.nodeName,
    containers: (pod.status?.containerStatuses ?? []).map((container) => ({
      name: container.name,
      ready: container.ready,
      restarts: container.restartCount,
      state: container.state ? Object.keys(container.state).find(Boolean) : undefined,
    })),
  };
}
