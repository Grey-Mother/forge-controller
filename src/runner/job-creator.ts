import { JobCreatorConfig, StationJobRequest, StationJobResult } from './runner.types';
import { BadRequestError, ConflictError } from '../helpers/errors';
import { JobsRepository } from '../integrations/k8s/k8s.jobs';
import { LabelKeys } from '../integrations/k8s/k8s.labels';
import { WorkerJob } from '../helpers/constants';
import { V1Job } from '@kubernetes/client-node';
import { logger } from '../helpers/logger';
import { jobName } from './job-name';

// NOTE: checked here, since the run id becomes a label value and Kubernetes would blame the template.
function normalizedRun(request: StationJobRequest): StationJobRequest {
  if (!WorkerJob.RUN_ID_PATTERN.test(request.runId))
    throw new BadRequestError(`Run id '${request.runId}' is not a UUID`);

  const run: StationJobRequest = { ...request, runId: request.runId.toLowerCase() };

  return run;
}

function workerEnv({ runId, ticket, station, attempt }: StationJobRequest): Record<string, string> {
  const env: Record<string, string> = {
    [WorkerJob.ENV.RUN_ID]: runId,
    [WorkerJob.ENV.TICKET]: ticket,
    [WorkerJob.ENV.STATION]: station,
    [WorkerJob.ENV.ATTEMPT]: String(attempt),
  };

  return env;
}

// NOTE: the run id is a checked UUID, so it is a valid label value; ticket and station may not be.
function runLabels(labels: LabelKeys, { runId }: StationJobRequest): Record<string, string> {
  const runLabel: Record<string, string> = { [labels.RUN_ID]: runId };

  return runLabel;
}

// NOTE: an existing Job of the same run counts as created, so a redelivered message starts no second worker.
export class JobCreator {
  constructor(
    private readonly jobs: Pick<JobsRepository, 'buildWorkerJob' | 'create' | 'get' | 'labels'>,
    private readonly config: JobCreatorConfig,
  ) {}

  async createForStation(request: StationJobRequest): Promise<StationJobResult> {
    const run: StationJobRequest = normalizedRun(request);
    const name: string = jobName(run);
    const env: Record<string, string> = workerEnv(run);
    const labels: Record<string, string> = runLabels(this.jobs.labels, run);
    const job: V1Job = this.jobs.buildWorkerJob({
      name,
      env,
      labels,
      ttlSecondsAfterFinished: this.config.ttlSecondsAfterFinished,
      activeDeadlineSeconds: this.config.activeDeadlineSeconds,
    });

    const created: boolean = await this.createUnlessExists(job, name, run);
    const result: StationJobResult = { name, created };

    return result;
  }

  private async createUnlessExists(
    job: V1Job,
    name: string,
    run: StationJobRequest,
  ): Promise<boolean> {
    try {
      await this.jobs.create(job);

      return true;
    } catch (err) {
      // NOTE: JobsRepository.create maps Kubernetes AlreadyExists (409) to ConflictError.
      if (!(err instanceof ConflictError)) throw err;

      await this.assertSameRun(name, run);

      // NOTE: the run's fields, since a cut or sanitized name cannot be matched to a ticket.
      logger.info({ job: name, ...run }, 'Worker Job already exists; the run counts as created');

      return false;
    }
  }

  // NOTE: a Job being deleted, gone, or of another run (a name collision) must not count as this run.
  private async assertSameRun(name: string, run: StationJobRequest): Promise<void> {
    const existing: V1Job | undefined = await this.jobs.get(name);
    const existingRunId: string | undefined = existing?.metadata?.labels?.[this.jobs.labels.RUN_ID];

    if (existing === undefined || existing.metadata?.deletionTimestamp)
      throw new ConflictError(`Job '${name}' is gone or being deleted; retry the run`);

    if (existingRunId !== run.runId)
      throw new ConflictError(
        `Job '${name}' belongs to run '${existingRunId}', not '${run.runId}'`,
      );
  }
}
