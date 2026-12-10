import { JobCreatorConfig, StationJobRequest, StationJobResult } from './runner.types';
import { JobsRepository } from '../integrations/k8s/k8s.jobs';
import { ConflictError } from '../helpers/errors';
import { WorkerJob } from '../helpers/constants';
import { V1Job } from '@kubernetes/client-node';
import { logger } from '../helpers/logger';
import { jobName } from './job-name';

function workerEnv({ ticket, station, attempt }: StationJobRequest): Record<string, string> {
  const env: Record<string, string> = {
    [WorkerJob.ENV.TICKET]: ticket,
    [WorkerJob.ENV.STATION]: station,
    [WorkerJob.ENV.ATTEMPT]: String(attempt),
  };

  return env;
}

/**
 * Concurrency step 3 (Create): one worker Job per run. The name comes from the run, so a
 * redelivered message hits AlreadyExists, which counts as success: the caller commits, and no
 * second worker starts. Any other error is thrown; nothing is created and the caller retries.
 *
 * The worker's credentials are a Secret provisioned at deploy time and referenced from the worker
 * Job template (envFrom), so the controller never reads or writes Secrets.
 */
export class JobCreator {
  constructor(
    private readonly jobs: Pick<JobsRepository, 'buildWorkerJob' | 'create'>,
    private readonly config: JobCreatorConfig,
  ) {}

  async createForStation(request: StationJobRequest): Promise<StationJobResult> {
    const name: string = jobName(request);
    const env: Record<string, string> = workerEnv(request);
    const job: V1Job = this.jobs.buildWorkerJob({
      name,
      env,
      ttlSecondsAfterFinished: this.config.ttlSecondsAfterFinished,
    });

    const created: boolean = await this.createUnlessExists(job, name);
    const result: StationJobResult = { name, created };

    return result;
  }

  private async createUnlessExists(job: V1Job, name: string): Promise<boolean> {
    try {
      await this.jobs.create(job);

      return true;
    } catch (err) {
      if (!(err instanceof ConflictError)) throw err;

      logger.info({ job: name }, 'Worker Job already exists; the run counts as created');

      return false;
    }
  }
}
