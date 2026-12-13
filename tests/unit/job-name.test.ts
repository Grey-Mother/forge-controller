import { StationJobRequest } from '../../src/runner/runner.types';
import { WorkerJob } from '../../src/helpers/constants';
import { jobName } from '../../src/runner/job-name';
import { randomUUID } from 'crypto';

const DNS_1123_LABEL: RegExp = /^[a-z0-9]([-a-z0-9]*[a-z0-9])?$/;
// NOTE: fixed, not random, so the pinned name below stays the same.
const PINNED_RUN_ID: string = '0b7d2f1e-4c3a-4e8b-9f61-2a5c7d9e1b34';

describe('jobName', function () {
  let request: StationJobRequest;
  let runId: string;

  beforeEach(function () {
    runId = randomUUID();
    request = { runId, ticket: 'FAC-123', station: 'build', attempt: 2 };
  });

  // NOTE: pinned, so a change to the hash or sanitizing cannot silently rename running Jobs.
  it('should read <ticket>-<station>-<attempt>-<run id> in lower case, then an 8-hex hash', function () {
    const pinned: StationJobRequest = { ...request, runId: PINNED_RUN_ID };
    const name: string = jobName(pinned);

    expect(name).toBe('fac-123-build-2-0b7d2f1e-4c3a-4e8b-9f61-2a5c7d9e1b34-d1e94186');
  });

  it('should give the same name for the same run', function () {
    const first: string = jobName(request);
    const second: string = jobName({ ...request });

    expect(second).toBe(first);
  });

  it('should give the same name for the same run id in either case', function () {
    const upper: string = jobName({ ...request, runId: runId.toUpperCase() });

    expect(upper).toBe(jobName(request));
  });

  it.each([
    { label: 'run id', change: { runId: '9f0c1a2b-3d4e-4f50-8a6b-7c8d9e0f1a2b' } },
    { label: 'attempt', change: { attempt: 3 } },
    { label: 'station', change: { station: 'test' } },
    { label: 'sanitized alike', change: { ticket: 'FAC_123' } },
    { label: 'split differently', change: { ticket: 'FAC', station: '123-build' } },
  ])('should give a different name when the run differs ($label)', function ({ change }) {
    const other: StationJobRequest = { ...request, ...change };
    const name: string = jobName(request);
    const otherName: string = jobName(other);

    expect(otherName).not.toBe(name);
  });

  it.each([
    { label: 'odd characters', change: { ticket: 'GM_42', station: 'Build.Stage/2', attempt: 0 } },
    { label: 'long parts', change: { ticket: 'a'.repeat(40), station: 'b'.repeat(40) } },
    { label: 'only the attempt and run id readable', change: { ticket: '__', station: '..' } },
    { label: 'dash at the cut', change: { ticket: 'x'.repeat(53), station: '-y' } },
    { label: 'upper-case run id', change: { runId: 'AB12CD34-0000-4000-8000-000000000000' } },
  ])('should be a valid Kubernetes name of at most 63 characters ($label)', function ({ change }) {
    const run: StationJobRequest = { ...request, ...change };
    const name: string = jobName(run);

    expect(name.length).toBeLessThanOrEqual(WorkerJob.NAME_MAX_LENGTH);
    expect(name).toMatch(DNS_1123_LABEL);
  });

  it('should keep long runs that differ only in the cut-off run id apart', function () {
    const longTicket: string = 'a'.repeat(WorkerJob.NAME_MAX_LENGTH);
    const otherRunId: string = randomUUID();
    const first: string = jobName({ ...request, ticket: longTicket });
    const second: string = jobName({ ...request, ticket: longTicket, runId: otherRunId });
    const firstPrefix: string = first.slice(0, WorkerJob.NAME_PREFIX_MAX_LENGTH);
    const secondPrefix: string = second.slice(0, WorkerJob.NAME_PREFIX_MAX_LENGTH);

    expect(secondPrefix).toBe(firstPrefix);
    expect(second).not.toBe(first);
  });
});
