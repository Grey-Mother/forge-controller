import { CommandParseResult, CommandType, MalformedCommand, StopCommand } from './runner.types';
import { key, parseJson, schemaDetail, uuid } from './station.message';
import { StationParseFailure } from './station.message';
import { JsonParseResult } from './runner.types';
import { Commands } from '../helpers/constants';
import { z } from 'zod';

const commandSchema: z.ZodType<{ type: string }> = z.object({
  type: z.string().min(1).max(Commands.TYPE_MAX_LENGTH),
});

// NOTE: only run_id can fail a stop: the other fields are for logs, so a bad one is left out.
const stopSchema: z.ZodType<StopCommand> = z.object({
  run_id: uuid.toLowerCase(),
  ticket_id: uuid.optional().catch(undefined),
  ticket_key: key.optional().catch(undefined),
  station: key.optional().catch(undefined),
  attempt: z.number().int().nonnegative().max(Commands.ATTEMPT_MAX).optional().catch(undefined),
  reason: z.string().max(Commands.REASON_MAX_LENGTH).optional().catch(undefined),
});

function isStop(type: string): boolean {
  const stop: boolean = type === Commands.STOP;

  return stop;
}

function schemaFailure(type: CommandType, error: z.ZodError): MalformedCommand {
  const detail: string = schemaDetail(error);
  const failure: MalformedCommand = { kind: 'malformed', type, reason: 'schema', detail };

  return failure;
}

function parseStop(json: unknown): CommandParseResult {
  const result: z.ZodSafeParseResult<StopCommand> = stopSchema.safeParse(json);

  if (!result.success) {
    const failure: MalformedCommand = schemaFailure(Commands.STOP, result.error);

    return failure;
  }

  return { kind: 'stop', data: result.data };
}

// NOTE: the type is read before the other fields, so a future command of another shape is never malformed.
export function parseCommand(value: Buffer | null): CommandParseResult {
  const parsed: JsonParseResult = parseJson(value);

  if (!parsed.success) {
    const { reason, detail }: StationParseFailure = parsed;

    return { kind: 'malformed', type: 'unknown', reason, detail };
  }

  const command: z.ZodSafeParseResult<{ type: string }> = commandSchema.safeParse(parsed.json);

  if (!command.success) {
    const failure: MalformedCommand = schemaFailure('unknown', command.error);

    return failure;
  }

  const { type }: { type: string } = command.data;

  if (!isStop(type)) return { kind: 'unknown_type', type };

  const stop: CommandParseResult = parseStop(parsed.json);

  return stop;
}
