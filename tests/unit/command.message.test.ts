import { CommandParseResult, StopCommand } from '../../src/runner/runner.types';
import { MAX_MESSAGE_BYTES } from '../../src/runner/station.message';
import { parseCommand } from '../../src/runner/command.message';
import { randomUUID } from 'crypto';

describe('parseCommand', function () {
  // NOTE: stands for any value of a payload that must not reach a log.
  const PAYLOAD_VALUE: string = 'do-not-log-me';

  let command: StopCommand;

  function encode(value: unknown): Buffer {
    const json: string = JSON.stringify(value);
    const encoded: Buffer = Buffer.from(json);

    return encoded;
  }

  function parse(fields: object): CommandParseResult {
    const value: Buffer = encode({ type: 'stop', ...command, ...fields });
    const result: CommandParseResult = parseCommand(value);

    return result;
  }

  beforeEach(function () {
    command = {
      run_id: randomUUID(),
      ticket_id: randomUUID(),
      ticket_key: 'GM-42',
      station: 'build',
      attempt: 1,
      reason: 'stopped',
    };
  });

  it('should accept a stop', function () {
    const result: CommandParseResult = parse({});

    expect(result).toEqual({ kind: 'stop', data: command });
  });

  it('should ignore extra fields', function () {
    const result: CommandParseResult = parse({ extra: PAYLOAD_VALUE });

    expect(result).toEqual({ kind: 'stop', data: command });
  });

  it('should lower an upper-case run id', function () {
    const result: CommandParseResult = parse({ run_id: command.run_id.toUpperCase() });

    expect(result).toEqual({ kind: 'stop', data: command });
  });

  it.each([
    { label: 'no value', value: null, reason: 'empty', detail: 'message has no value' },
    {
      label: 'an empty value',
      value: Buffer.alloc(0),
      reason: 'empty',
      detail: 'message has no value',
    },
    {
      label: 'a value over the limit',
      value: Buffer.alloc(MAX_MESSAGE_BYTES + 1),
      reason: 'too_large',
      detail: `value is ${MAX_MESSAGE_BYTES + 1} bytes; the limit is ${MAX_MESSAGE_BYTES}`,
    },
    {
      label: 'bad JSON',
      value: Buffer.from(`{${PAYLOAD_VALUE}`),
      reason: 'json',
      detail: 'value is not valid JSON',
    },
    {
      label: 'JSON that is not an object',
      value: Buffer.from(`"${PAYLOAD_VALUE}"`),
      reason: 'schema',
      detail: '✖ Invalid input: expected object, received string',
    },
    {
      label: 'no type',
      value: Buffer.from(`{"reason":"${PAYLOAD_VALUE}"}`),
      reason: 'schema',
      detail: '✖ Invalid input: expected string, received undefined\n  → at type',
    },
    {
      label: 'an empty type',
      value: Buffer.from('{"type":""}'),
      reason: 'schema',
      detail: '✖ Too small: expected string to have >=1 characters\n  → at type',
    },
    {
      label: 'a type over 63 characters',
      value: Buffer.from(`{"type":"${'a'.repeat(64)}"}`),
      reason: 'schema',
      detail: '✖ Too big: expected string to have <=63 characters\n  → at type',
    },
  ])('should call $label malformed', function ({ value, reason, detail }) {
    const result: CommandParseResult = parseCommand(value);

    expect(result).toEqual({ kind: 'malformed', type: 'unknown', reason, detail });
  });

  it.each([
    {
      label: 'missing',
      run_id: undefined,
      detail: '✖ Invalid input: expected string, received undefined\n  → at run_id',
    },
    { label: 'empty', run_id: '', detail: '✖ Invalid GUID\n  → at run_id' },
    { label: 'not a UUID', run_id: PAYLOAD_VALUE, detail: '✖ Invalid GUID\n  → at run_id' },
    {
      label: 'a UUID followed by a selector',
      run_id: `${randomUUID()},a=b`,
      detail: '✖ Invalid GUID\n  → at run_id',
    },
  ])('should call a stop malformed when its run id is $label', function ({ run_id, detail }) {
    const result: CommandParseResult = parse({ run_id });

    expect(result).toEqual({ kind: 'malformed', type: 'stop', reason: 'schema', detail });
  });

  it.each([
    { label: 'without a run id', fields: { type: 'pause', run_id: undefined } },
    { label: 'with fields of another shape', fields: { type: 'pause', run_id: 7, attempt: 'x' } },
  ])('should keep the type of an unknown command $label', function ({ fields }) {
    const result: CommandParseResult = parse(fields);

    expect(result).toEqual({ kind: 'unknown_type', type: 'pause' });
  });

  it.each([
    { field: 'ticket_id', label: 'missing', value: undefined },
    { field: 'ticket_id', label: 'not a UUID', value: 'GM-42' },
    { field: 'ticket_key', label: 'missing', value: undefined },
    { field: 'ticket_key', label: 'not a key', value: 'GM 42' },
    { field: 'station', label: 'missing', value: undefined },
    { field: 'station', label: 'not a string', value: 1 },
    { field: 'attempt', label: 'missing', value: undefined },
    { field: 'attempt', label: 'not a number', value: 'one' },
    { field: 'reason', label: 'missing', value: undefined },
    { field: 'reason', label: 'over 200 characters', value: 'a'.repeat(201) },
  ])('should accept a stop whose $field is $label, without it', function ({ field, value }) {
    const result: CommandParseResult = parse({ [field]: value });

    expect(result).toEqual({ kind: 'stop', data: { ...command, [field]: undefined } });
  });

  it('should keep the longest valid type of an unknown command', function () {
    const type: string = 'a'.repeat(63);
    const result: CommandParseResult = parse({ type });

    expect(result).toEqual({ kind: 'unknown_type', type });
  });

  it('should keep the longest valid reason of a stop', function () {
    const reason: string = 'a'.repeat(200);
    const result: CommandParseResult = parse({ reason });

    expect(result).toEqual({ kind: 'stop', data: { ...command, reason } });
  });
});
