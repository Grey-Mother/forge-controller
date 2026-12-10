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

// NOTE: AlreadyExists counts as created, so a redelivered message starts no second worker.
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

    const created: boolean = await this.createUnlessExists(job, name, request);
    const result: StationJobResult = { name, created };

    return result;
  }

  private async createUnlessExists(
    job: V1Job,
    name: string,
    request: StationJobRequest,
  ): Promise<boolean> {
    try {
      await this.jobs.create(job);

      return true;
    } catch (err) {
      // NOTE: JobsRepository.create maps Kubernetes AlreadyExists (409) to ConflictError.
      if (!(err instanceof ConflictError)) throw err;

      // NOTE: the run's fields, since a cut or sanitized name cannot be matched to a ticket.
      logger.info(
        { job: name, ...request },
        'Worker Job already exists; the run counts as created',
      );

      return false;
    }
  }
}
