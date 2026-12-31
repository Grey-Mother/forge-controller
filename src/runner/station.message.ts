import {
  AGENT_TYPE_RULE,
  GITHUB_ORG_RULE,
  isAgentType,
  isGithubOrg,
} from '../integrations/k8s/k8s.template';
import type { JsonParseResult } from './runner.types';
import { WorkerJob } from '../helpers/constants';
import { z } from 'zod';

/**
 * A `station.requested` message: run `station` for the ticket `ticket_id` (`ticket_key`, e.g. `GM-42`), across
 * `repositories` (`owner/repo`, none before the ticket is planned). `run_id` names this run; `attempt` tells retries of the same
 * station apart; `agent_type` says which agent does the work; `organization` names the GitHub organization the ticket belongs to.
 * Field names match the wire. Extra fields are ignored, so producers can add some
 * without breaking the runner.
 */
// Any 8-4-4-4-12 hex id, like forge-api's `format: uuid`. z.uuid() also checks the RFC version and
// variant digits, so it would drop ids forge-api accepts.
export const uuid = z.guid();

// GitHub never issues "." or ".." as an owner or repo name; they would also escape a clone path.
const repository = z
  .string()
  .regex(/^[\w.-]+\/[\w.-]+$/, 'must be owner/repo')
  .refine(
    (name) => name.split('/').every((part) => part !== '.' && part !== '..'),
    'owner and repo must not be "." or ".."',
  );

// Ticket keys (GM-42) and station names (build) go into logs and, from GM-015, Job names and
// labels: so a valid Kubernetes label value, at most 63 letters, digits, '.', '_' or '-'.
export const key = z
  .string()
  .min(1)
  .max(63)
  .regex(/^[A-Za-z0-9][A-Za-z0-9._-]*$/, "must be letters, digits, '.', '_' or '-'");

// A GitHub login means the same in either case, so capitals are taken here and lowered before the
// value fills __GITHUB_ORG__; the rest is that placeholder's own rule.
const organization = z
  .string()
  .refine((login) => isGithubOrg(login.toLowerCase()), `must be ${GITHUB_ORG_RULE}, in any case`);

const stationRequestedSchema = z.object({
  run_id: uuid,
  ticket_id: uuid,
  // The ticket check looks the ticket up by id (forge-api `GET /v1/tickets/{id}`); the key is for logs.
  ticket_key: key,
  station: key,
  // Which agent runs the station (plan, code, review...). It names the agent's prompt and tools
  // in the worker Job, so it is checked with the Job template's own rule for __AGENT_TYPE__.
  // Required: forge-api sends it with every request (its stationRequestedSchema), and the station
  // cannot stand in for it, since the build station runs the code agent.
  agent_type: z.string().refine(isAgentType, `must be ${AGENT_TYPE_RULE}`),
  attempt: z.number().int().nonnegative().max(1000),
  // Empty on a plan run of a ticket without any: its plan is what names them.
  repositories: z.array(repository),
  // The ticket's GitHub organization. It picks the organization's own Secrets and ConfigMaps in
  // the worker Job, through __GITHUB_ORG__. Required: a request without it could never fill a
  // template that has the placeholder, so it is dropped here instead of retried forever.
  organization,
  // NOTE: only a run on its creator's plan has one; it is a secret, so no log or error may print it.
  run_code: z
    .string()
    .regex(WorkerJob.RUN_CODE_PATTERN, `must be ${WorkerJob.RUN_CODE_RULE}`)
    .optional(),
  // NOTE: a secret, like run_code, but it says nothing about who pays for the run.
  mcp_code: z
    .string()
    .regex(WorkerJob.RUN_CODE_PATTERN, `must be ${WorkerJob.RUN_CODE_RULE}`)
    .optional(),
});

export type StationRequested = z.infer<typeof stationRequestedSchema>;

export function isOnAiPlan({ run_code: runCode }: StationRequested): boolean {
  const onPlan: boolean = runCode !== undefined;

  return onPlan;
}

// A station request is a few hundred bytes. Anything far bigger is dropped unparsed: zod reports
// one issue per bad array element, so a 1 MB array of bad repositories would take hundreds of MB.
export const MAX_MESSAGE_BYTES = 64 * 1024;

// The schema detail lists this many issues at most; the rest are only counted.
const MAX_DETAIL_ISSUES = 10;

// empty: no value (e.g. a tombstone). too_large: over MAX_MESSAGE_BYTES. json: not JSON.
// schema: JSON, but not a station request.
export const MALFORMED_REASONS = ['empty', 'too_large', 'json', 'schema'] as const;
export type MalformedReason = (typeof MALFORMED_REASONS)[number];

export type StationParseFailure = { success: false; reason: MalformedReason; detail: string };

export type StationParseResult = { success: true; data: StationRequested } | StationParseFailure;

// NOTE: shared with command.message.ts, so both topics have the same size and JSON limits.
export function parseJson(value: Buffer | null): JsonParseResult {
  if (!value?.length) return { success: false, reason: 'empty', detail: 'message has no value' };

  if (value.length > MAX_MESSAGE_BYTES) {
    return {
      success: false,
      reason: 'too_large',
      detail: `value is ${value.length} bytes; the limit is ${MAX_MESSAGE_BYTES}`,
    };
  }

  try {
    // toString keeps a UTF-8 byte order mark, which JSON.parse rejects.
    const json: unknown = JSON.parse(value.toString('utf8').replace(/^\uFEFF/, ''));

    return { success: true, json };
  } catch {
    // Not JSON.parse's message: it quotes the payload.
    return { success: false, reason: 'json', detail: 'value is not valid JSON' };
  }
}

// Paths and expected types only: zod's messages do not echo the received values.
export function schemaDetail({ issues }: z.ZodError): string {
  const more: number = issues.length - MAX_DETAIL_ISSUES;
  const listed: string = z.prettifyError(new z.ZodError(issues.slice(0, MAX_DETAIL_ISSUES)));
  const detail: string = more > 0 ? `${listed}\n(${more} more issues)` : listed;

  return detail;
}

export function parseStationRequested(value: Buffer | null): StationParseResult {
  const parsed: JsonParseResult = parseJson(value);

  if (!parsed.success) return parsed;

  const result: StationParseResult = parseStationRequest(parsed.json);

  return result;
}

// NOTE: apart from the Kafka message, since a poll's answer is already JSON.
export function parseStationRequest(json: unknown): StationParseResult {
  const result: z.ZodSafeParseResult<StationRequested> = stationRequestedSchema.safeParse(json);

  if (!result.success) {
    const detail: string = schemaDetail(result.error);

    return { success: false, reason: 'schema', detail };
  }

  return { success: true, data: result.data };
}
