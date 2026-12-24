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

// Everything below mirrors the API server's own checks on the fields a run controls, so a request
// it would reject is a 400 here. A 422 that still comes back is about the Job template (server side).

// A label key: an optional DNS-subdomain prefix and '/', then a name of up to 63 characters.
const LABEL_NAME = /^[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$/;
const DNS_SUBDOMAIN = /^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$/;
// Kubernetes sets these on a Job's pods; a different value would not match the Job's selector.
const RESERVED_LABEL_KEYS: ReadonlySet<string> = new Set([
  'controller-uid',
  'job-name',
  'batch.kubernetes.io/controller-uid',
  'batch.kubernetes.io/job-name',
]);

const labelKey = z
  .string()
  .refine((key) => {
    const slash: number = key.lastIndexOf('/');
    const prefix: string | undefined = slash === -1 ? undefined : key.slice(0, slash);
    const name: string = key.slice(slash + 1);

    return (
      name.length <= 63 &&
      LABEL_NAME.test(name) &&
      (prefix === undefined || (prefix.length <= 253 && DNS_SUBDOMAIN.test(prefix)))
    );
  }, 'must be a Kubernetes label key ([prefix/]name)')
  .refine((key) => !RESERVED_LABEL_KEYS.has(key), 'is set by Kubernetes on Job pods');

const labelValue = z
  .string()
  .max(63)
  .regex(/^([A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?)?$/, 'must be a Kubernetes label value');

// The strict rule every Kubernetes version accepts (newer ones allow more).
// Kubernetes also rejects "." and names starting with "..".
const envName = z
  .string()
  .regex(/^[-._a-zA-Z][-._a-zA-Z0-9]*$/, 'must be a valid environment variable name')
  .refine((name) => name !== '.' && !name.startsWith('..'), 'must not be "." or start with ".."');

export const listQuerySchema = z.object({ labelSelector: z.string().min(1).optional() }).strict();

export const createJobSchema = z
  .object({
    // Also the run id that fills the template's __RUN_ID__, as in the agent's contract.
    name: dnsLabel,
    // Optional: a template that describes the whole pod, as the agent's does, needs none. Given,
    // it is the image of the 'worker' container, which is added when the template has none.
    image: z
      .string()
      .regex(/^\S+$/, 'must be a non-empty image reference without spaces')
      .optional(),
    // The values for the template's other placeholders: __AGENT_TYPE__, __MODEL__ (default: the
    // template's default-model), __TICKET_ID__ (default: empty) and __GITHUB_ORG__ (no default: a
    // template with that placeholder needs it). Each is checked against its placeholder's rule
    // when the template has that placeholder, and is not used otherwise.
    agentType: z.string().optional(),
    model: z.string().optional(),
    ticketId: z.string().optional(),
    githubOrg: z.string().optional(),
    // Non-empty: an empty array would replace the template's command/args with nothing.
    command: z.array(z.string()).min(1).optional(),
    args: z.array(z.string()).min(1).optional(),
    env: z.record(envName, z.string()).optional(),
    labels: z.record(labelKey, labelValue).optional(),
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
