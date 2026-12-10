import { z } from 'zod';

/**
 * A `station.requested` message: run `station` for the ticket `ticket_id` (`ticket_key`, e.g. `GM-42`), across
 * `repositories` (`owner/repo`). `run_id` names this run; `attempt` tells retries of the same
 * station apart. Field names match the wire. Extra fields are ignored, so producers can add some
 * without breaking the runner.
 */
// Any 8-4-4-4-12 hex id, like forge-api's `format: uuid`. z.uuid() also checks the RFC version and
// variant digits, so it would drop ids forge-api accepts.
const uuid = z.guid();

// GitHub never issues "." or ".." as an owner or repo name; they would also escape a clone path.
const repository = z
  .string()
  .regex(/^[\w.-]+\/[\w.-]+$/, 'must be owner/repo')
  .refine(
    (name) => name.split('/').every((part) => part !== '.' && part !== '..'),
    'owner and repo must not be "." or ".."',
  );

const stationRequestedSchema = z.object({
  run_id: uuid,
  ticket_id: uuid,
  // The ticket check looks the ticket up by id (forge-api `GET /v1/tickets/{id}`); the key is for logs.
  ticket_key: z.string().min(1),
  station: z.string().min(1),
  attempt: z.number().int().nonnegative(),
  repositories: z.array(repository).min(1),
});

export type StationRequested = z.infer<typeof stationRequestedSchema>;

// empty: no value (e.g. a tombstone). json: not JSON. schema: JSON, but not a station request.
type MalformedReason = 'empty' | 'json' | 'schema';

type StationParseResult =
  | { success: true; data: StationRequested }
  | { success: false; reason: MalformedReason; detail: string };

export function parseStationRequested(value: Buffer | null): StationParseResult {
  if (!value?.length) return { success: false, reason: 'empty', detail: 'message has no value' };

  let json: unknown;

  try {
    json = JSON.parse(value.toString('utf8'));
  } catch {
    // Not JSON.parse's message: it quotes the payload.
    return { success: false, reason: 'json', detail: 'value is not valid JSON' };
  }

  const result = stationRequestedSchema.safeParse(json);

  if (!result.success) {
    // Paths and expected types only: zod's messages do not echo the received values.
    return { success: false, reason: 'schema', detail: z.prettifyError(result.error) };
  }

  return { success: true, data: result.data };
}
