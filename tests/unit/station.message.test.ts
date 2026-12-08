import { parseStationRequested } from '../../src/runner/station.message';

const valid = { ticket: 'FAC-123', station: 'build', attempt: 1 };
const encode = (value: unknown): Buffer => Buffer.from(JSON.stringify(value));

describe('parseStationRequested', function () {
  it('should accept a valid message', function () {
    expect(parseStationRequested(encode(valid))).toEqual({ success: true, data: valid });
  });

  it('should accept attempt 0 and ignore extra fields', function () {
    expect(parseStationRequested(encode({ ...valid, attempt: 0, extra: 'x' }))).toEqual({
      success: true,
      data: { ...valid, attempt: 0 },
    });
  });

  it.each([null, Buffer.alloc(0)])('should reject %j as empty', function (value) {
    expect(parseStationRequested(value)).toMatchObject({ success: false, reason: 'empty' });
  });

  it('should reject a value that is not JSON', function () {
    expect(parseStationRequested(Buffer.from('{"ticket": "secret-xyz", oops'))).toEqual({
      success: false,
      reason: 'json',
      detail: 'value is not valid JSON',
    });
  });

  it.each([
    ['a JSON array', []],
    ['a JSON string', 'FAC-123'],
    ['a missing ticket', { station: 'build', attempt: 1 }],
    ['an empty ticket', { ...valid, ticket: '' }],
    ['a numeric ticket', { ...valid, ticket: 123 }],
    ['a missing station', { ticket: 'FAC-123', attempt: 1 }],
    ['an empty station', { ...valid, station: '' }],
    ['a missing attempt', { ticket: 'FAC-123', station: 'build' }],
    ['a string attempt', { ...valid, attempt: '1' }],
    ['a fractional attempt', { ...valid, attempt: 1.5 }],
    ['a negative attempt', { ...valid, attempt: -1 }],
  ])('should reject %s as schema', function (_name, value) {
    const result = parseStationRequested(encode(value));

    expect(result).toMatchObject({ success: false, reason: 'schema' });
  });

  it('should not echo the received values in the schema detail', function () {
    const result = parseStationRequested(encode({ ...valid, ticket: 42, station: 'secret-xyz' }));

    expect(result.success).toBe(false);
    expect(result.success === false && result.detail).toContain('ticket');
    expect(result.success === false && result.detail).not.toContain('42');
  });
});
