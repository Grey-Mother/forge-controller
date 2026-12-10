import { StationJobRequest } from '../../src/runner/runner.types';
import { jobName } from '../../src/runner/job-name';

const DNS_1123_LABEL: RegExp = /^[a-z0-9]([-a-z0-9]*[a-z0-9])?$/;

describe('jobName', function () {
  let request: StationJobRequest;

  beforeEach(function () {
    request = { ticket: 'FAC-123', station: 'build', attempt: 2 };
  });

  it('should read <ticket>-<station>-<attempt> in lower case, then an 8-hex hash', function () {
    const name: string = jobName(request);

    expect(name).toMatch(/^fac-123-build-2-[0-9a-f]{8}$/);
  });

  it('should give the same name for the same run', function () {
    const first: string = jobName(request);
    const second: string = jobName({ ...request });

    expect(second).toBe(first);
  });

  it.each([
    { label: 'attempt', other: { ticket: 'FAC-123', station: 'build', attempt: 3 } },
    { label: 'station', other: { ticket: 'FAC-123', station: 'test', attempt: 2 } },
    { label: 'sanitized alike', other: { ticket: 'FAC_123', station: 'build', attempt: 2 } },
    { label: 'split differently', other: { ticket: 'FAC', station: '123-build', attempt: 2 } },
  ])('should give a different name when the run differs ($label)', function ({ other }) {
    const name: string = jobName(request);
    const otherName: string = jobName(other);

    expect(otherName).not.toBe(name);
  });

  it.each([
    { label: 'odd characters', run: { ticket: 'GM_42', station: 'Build.Stage/2', attempt: 0 } },
    { label: 'long parts', run: { ticket: 'a'.repeat(40), station: 'b'.repeat(40), attempt: 1 } },
    { label: 'nothing readable', run: { ticket: '__', station: '..', attempt: 1 } },
    { label: 'dash at the cut', run: { ticket: 'x'.repeat(53), station: '-y', attempt: 1 } },
  ])('should be a valid Kubernetes name of at most 63 characters ($label)', function ({ run }) {
    const name: string = jobName(run);

    expect(name.length).toBeLessThanOrEqual(63);
    expect(name).toMatch(DNS_1123_LABEL);
  });

  it('should keep long runs that differ only in the tail apart', function () {
    const first: string = jobName({ ticket: 'a'.repeat(60), station: 'build', attempt: 1 });
    const second: string = jobName({ ticket: 'a'.repeat(60), station: 'test', attempt: 1 });

    expect(first.slice(0, 54)).toBe(second.slice(0, 54));
    expect(second).not.toBe(first);
  });
});
