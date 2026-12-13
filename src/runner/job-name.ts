import { Common, WorkerJob } from '../helpers/constants';
import { StationJobRequest } from './runner.types';
import { createHash } from 'crypto';

// NOTE: JSON keeps the parts apart, so ('a-b', 'c') and ('a', 'b-c') hash differently.
// NOTE: a UUID's case carries no meaning, so the same run id in either case gets the same hash.
function runHash({ ticket, station, attempt, runId }: StationJobRequest): string {
  const key: string = JSON.stringify([ticket, station, attempt, runId.toLowerCase()]);
  const digest: string = createHash(WorkerJob.NAME_HASH_ALGORITHM)
    .update(key)
    .digest(WorkerJob.NAME_HASH_ENCODING);

  const hash: string = digest.slice(0, WorkerJob.NAME_HASH_LENGTH);

  return hash;
}

// NOTE: never empty, since the attempt number always leaves a digit.
function readablePrefix({ ticket, station, attempt, runId }: StationJobRequest): string {
  const parts: string[] = [ticket, station, String(attempt), runId];
  const joined: string = parts.join(WorkerJob.NAME_SEPARATOR).toLowerCase();
  const sanitized: string = joined.replace(WorkerJob.NAME_INVALID_CHARS, WorkerJob.NAME_SEPARATOR);
  const cut: string = sanitized.slice(0, WorkerJob.NAME_PREFIX_MAX_LENGTH);
  const prefix: string = cut.replace(WorkerJob.NAME_EDGE_DASHES, Common.EMPTY_STRING);

  return prefix;
}

// NOTE: the hash keeps runs that sanitize or cut alike apart, so AlreadyExists only means the same run.
export function jobName(request: StationJobRequest): string {
  const hash: string = runHash(request);
  const prefix: string = readablePrefix(request);
  const name: string = [prefix, hash].join(WorkerJob.NAME_SEPARATOR);

  return name;
}
