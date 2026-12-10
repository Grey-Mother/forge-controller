import { StationJobRequest } from './runner.types';
import { WorkerJob } from '../helpers/constants';
import { createHash } from 'crypto';

function hasPrefix(prefix: string): boolean {
  return prefix.length > 0;
}

// NOTE: JSON keeps the parts apart, so ('a-b', 'c') and ('a', 'b-c') hash differently.
function runHash({ ticket, station, attempt }: StationJobRequest): string {
  const key: string = JSON.stringify([ticket, station, attempt]);
  const digest: string = createHash('sha256').update(key).digest('hex');
  const hash: string = digest.slice(0, WorkerJob.NAME_HASH_LENGTH);

  return hash;
}

function readablePrefix({ ticket, station, attempt }: StationJobRequest): string {
  const maxLength: number = WorkerJob.NAME_MAX_LENGTH - WorkerJob.NAME_HASH_LENGTH - 1;
  const joined: string = `${ticket}-${station}-${attempt}`.toLowerCase();
  const sanitized: string = joined.replace(WorkerJob.NAME_INVALID_CHARS, '-');
  const prefix: string = sanitized.slice(0, maxLength).replace(WorkerJob.NAME_EDGE_DASHES, '');

  return prefix;
}

/**
 * The worker Job's name: `<ticket>-<station>-<attempt>` in lower case, cut to fit, then an 8-hex
 * hash of the raw run. Sanitizing and cutting can make two runs read alike ('GM_42' and 'GM-42');
 * the hash keeps their names apart, so AlreadyExists only ever means the same run.
 */
export function jobName(request: StationJobRequest): string {
  const hash: string = runHash(request);
  const prefix: string = readablePrefix(request);
  const name: string = hasPrefix(prefix) ? `${prefix}-${hash}` : hash;

  return name;
}
