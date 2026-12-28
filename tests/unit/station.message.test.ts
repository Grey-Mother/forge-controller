import { parseStationRequested, StationParseResult } from '../../src/runner/station.message';
import { MAX_MESSAGE_BYTES, StationRequested } from '../../src/runner/station.message';

const valid = {
  run_id: '3f1c2a9e-7b4d-4e0a-9c61-2d8f5b7a1e44',
  ticket_id: '9b2e6c1d-0a3f-4c8b-8e7d-5f4a2b1c9d07',
  ticket_key: 'GM-42',
  station: 'build',
  agent_type: 'code',
  attempt: 1,
  repositories: ['grey-mother/forge', 'grey-mother/agent'],
  organization: 'grey-mother',
};
const encode = (value: unknown): Buffer => Buffer.from(JSON.stringify(value));

describe('parseStationRequested', function () {
  const NOT_A_CODE: string = 'must be 64 lower-case hex characters';

  it('should accept a valid message', function () {
    expect(parseStationRequested(encode(valid))).toEqual({ success: true, data: valid });
  });

  it('should accept attempt 0 and ignore extra fields', function () {
    expect(parseStationRequested(encode({ ...valid, attempt: 0, extra: 'x' }))).toEqual({
      success: true,
      data: { ...valid, attempt: 0 },
    });
  });

  it.each(['grey-mother', 'Grey-Mother', '123', 'a', `${'a'.repeat(38)}1`])(
    'should accept the organization %s',
    function (organization) {
      const message = { ...valid, organization };

      expect(parseStationRequested(encode(message))).toEqual({ success: true, data: message });
    },
  );

  it('should accept a message without repositories, as before its ticket is planned', function () {
    const message = { ...valid, station: 'plan', agent_type: 'plan', repositories: [] };

    expect(parseStationRequested(encode(message))).toEqual({ success: true, data: message });
  });

  it('should accept ids forge-api accepts that are not RFC version/variant UUIDs', function () {
    const ids = {
      run_id: '00000000-0000-0000-0000-000000000000',
      ticket_id: '9b2e6c1d-0a3f-4c8b-ce7d-5f4a2b1c9d07',
    };

    expect(parseStationRequested(encode({ ...valid, ...ids }))).toEqual({
      success: true,
      data: { ...valid, ...ids },
    });
  });

  it('should keep a valid run code', function () {
    const message: StationRequested = { ...valid, run_code: '0123456789abcdef'.repeat(4) };
    const value: Buffer = encode(message);
    const result: StationParseResult = parseStationRequested(value);

    expect(result).toEqual({ success: true, data: message });
  });

  it.each([
    { label: 'too short', run_code: 'ab12'.repeat(15) },
    { label: 'too long', run_code: 'ab12'.repeat(17) },
    { label: 'not hex', run_code: 'xyz9'.repeat(16) },
    { label: 'upper-case', run_code: 'AB12'.repeat(16) },
    { label: 'followed by a line break', run_code: `${'ab12'.repeat(16)}\n` },
    { label: 'empty', run_code: '' },
  ])('should refuse a run code that is $label, without printing it', function ({ run_code }) {
    const value: Buffer = encode({ ...valid, run_code });
    const result: StationParseResult = parseStationRequested(value);

    expect(result).toEqual({
      success: false,
      reason: 'schema',
      detail: `✖ ${NOT_A_CODE}\n  → at run_code`,
    });
  });

  it.each([
    { label: 'alone', codes: { mcp_code: 'cd34'.repeat(16) } },
    {
      label: 'next to a run code',
      codes: { mcp_code: 'cd34'.repeat(16), run_code: 'ab12'.repeat(16) },
    },
  ])('should keep a valid MCP code $label', function ({ codes }) {
    const message: StationRequested = { ...valid, ...codes };
    const value: Buffer = encode(message);
    const result: StationParseResult = parseStationRequested(value);

    expect(result).toEqual({ success: true, data: message });
  });

  it.each([
    { label: 'too short', mcp_code: 'cd34'.repeat(15) },
    { label: 'too long', mcp_code: 'cd34'.repeat(17) },
    { label: 'not hex', mcp_code: 'xyz9'.repeat(16) },
    { label: 'upper-case', mcp_code: 'CD34'.repeat(16) },
    { label: 'followed by a line break', mcp_code: `${'cd34'.repeat(16)}\n` },
    { label: 'empty', mcp_code: '' },
  ])('should refuse an MCP code that is $label, without printing it', function ({ mcp_code }) {
    const value: Buffer = encode({ ...valid, mcp_code });
    const result: StationParseResult = parseStationRequested(value);

    expect(result).toEqual({
      success: false,
      reason: 'schema',
      detail: `✖ ${NOT_A_CODE}\n  → at mcp_code`,
    });
  });

  it.each([null, Buffer.alloc(0)])('should reject %j as empty', function (value) {
    expect(parseStationRequested(value)).toMatchObject({ success: false, reason: 'empty' });
  });

  it('should accept a 63-character ticket_key and station with dots and underscores', function () {
    const message = { ...valid, ticket_key: 'G'.repeat(63), station: 'unit_tests.v2' };

    expect(parseStationRequested(encode(message))).toEqual({ success: true, data: message });
  });

  it('should accept a message with a UTF-8 byte order mark', function () {
    const value = Buffer.concat([
      Buffer.from([0xef, 0xbb, 0xbf]),
      Buffer.from(JSON.stringify(valid)),
    ]);

    expect(parseStationRequested(value)).toEqual({ success: true, data: valid });
  });

  it('should reject a value over the size limit without parsing it', function () {
    const parse = vi.spyOn(JSON, 'parse');
    const value = Buffer.alloc(MAX_MESSAGE_BYTES + 1, ' ');

    expect(parseStationRequested(value)).toMatchObject({ success: false, reason: 'too_large' });
    expect(parse).not.toHaveBeenCalled();
    parse.mockRestore();
  });

  it('should list at most ten schema issues and count the rest', function () {
    const result = parseStationRequested(
      Buffer.from(JSON.stringify({ ...valid, repositories: Array(25).fill('no-slash') })),
    );

    expect(result).toMatchObject({ success: false, reason: 'schema' });
    const detail: string = (result as { detail: string }).detail;
    expect(detail.match(/✖/g)).toHaveLength(10);
    expect(detail).toContain('(15 more issues)');
  });

  it('should reject a value that is not JSON', function () {
    expect(parseStationRequested(Buffer.from('{"ticket": "secret-xyz", oops'))).toEqual({
      success: false,
      reason: 'json',
      detail: 'value is not valid JSON',
    });
  });

  const without = (key: keyof typeof valid) =>
    Object.fromEntries(Object.entries(valid).filter(([name]) => name !== key));

  it.each([
    ['a JSON array', []],
    ['a JSON string', 'GM-42'],
    ['the old ticket field instead of ticket_key', { ...without('ticket_key'), ticket: 'GM-42' }],
    ['a missing run_id', without('run_id')],
    ['a missing agent_type', without('agent_type')],
    ['an agent_type with a capital', { ...valid, agent_type: 'Code' }],
    ['an agent_type that would break the Job template', { ...valid, agent_type: 'code\nx: y' }],
    ['an agent_type that ends with a dash', { ...valid, agent_type: 'code-' }],
    ['an agent_type over 57 characters', { ...valid, agent_type: 'a'.repeat(58) }],
    ['an agent_type that YAML reads as a boolean', { ...valid, agent_type: 'true' }],
    ['a numeric agent_type', { ...valid, agent_type: 1 }],
    ['a run_id that is not a UUID', { ...valid, run_id: 'run-1' }],
    ['a missing ticket_id', without('ticket_id')],
    ['a ticket_id that is not a UUID', { ...valid, ticket_id: 'GM-42' }],
    ['a missing ticket_key', without('ticket_key')],
    ['an empty ticket_key', { ...valid, ticket_key: '' }],
    ['a numeric ticket_key', { ...valid, ticket_key: 42 }],
    ['a missing station', without('station')],
    ['an empty station', { ...valid, station: '' }],
    ['a missing attempt', without('attempt')],
    ['a string attempt', { ...valid, attempt: '1' }],
    ['a fractional attempt', { ...valid, attempt: 1.5 }],
    ['a negative attempt', { ...valid, attempt: -1 }],
    ['an attempt over 1000', { ...valid, attempt: 1001 }],
    ['a ticket_key over 63 characters', { ...valid, ticket_key: 'G'.repeat(64) }],
    ['a ticket_key with a space', { ...valid, ticket_key: 'GM 42' }],
    ['a station with a slash', { ...valid, station: 'build/../x' }],
    ['a station starting with "-"', { ...valid, station: '-build' }],
    ['missing repositories', without('repositories')],
    ['a repository that is not owner/repo', { ...valid, repositories: ['forge'] }],
    ['a non-string repository', { ...valid, repositories: [42] }],
    ['a ".." repository', { ...valid, repositories: ['../..'] }],
    ['a "." owner', { ...valid, repositories: ['./forge'] }],
    ['a ".." repo name', { ...valid, repositories: ['grey-mother/..'] }],
    ['a ticket_id with a wrong shape', { ...valid, ticket_id: '9b2e6c1d0a3f4c8b8e7d5f4a2b1c9d07' }],
    ['a missing organization', without('organization')],
    ['an empty organization', { ...valid, organization: '' }],
    ['a null organization', { ...valid, organization: null }],
    ['a numeric organization', { ...valid, organization: 42 }],
    ['an organization over 39 characters', { ...valid, organization: 'a'.repeat(40) }],
    ['an organization that ends with a dash', { ...valid, organization: 'grey-' }],
    ['an organization with a slash', { ...valid, organization: 'grey-mother/forge' }],
    ['an organization that would break the Job template', { ...valid, organization: 'a\nx: y' }],
    ['a null mcp_code', { ...valid, mcp_code: null }],
    ['a numeric mcp_code', { ...valid, mcp_code: 42 }],
  ])('should reject %s as schema', function (_name, value) {
    const result = parseStationRequested(encode(value));

    expect(result).toMatchObject({ success: false, reason: 'schema' });
  });

  it('should not echo the received values in the schema detail', function () {
    const result = parseStationRequested(
      encode({ ...valid, ticket_key: 42, station: 'secret-xyz' }),
    );

    expect(result.success).toBe(false);
    expect(result.success === false && result.detail).toContain('ticket_key');
    expect(result.success === false && result.detail).not.toContain('42');
  });
});
