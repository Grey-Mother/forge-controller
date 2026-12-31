import { JobCreatorConfig, StationJobRequest, StationJobResult } from './runner.types';
import { TemplateValues } from '../integrations/k8s/k8s.template';
import { templateValuesFor } from './template-values';
import { StationRequested } from './station.message';
import { BadRequestError, ConflictError } from '../helpers/errors';
import { JobsRepository } from '../integrations/k8s/k8s.jobs';
import { LabelKeys } from '../integrations/k8s/k8s.labels';
import { WorkerJob } from '../helpers/constants';
import { V1Job } from '@kubernetes/client-node';
import { logger } from '../helpers/logger';
import { jobName } from './job-name';

// NOTE: checked here, since the run id becomes a label value and Kubernetes would blame the template.
function normalizedRun({
  run_id,
  ticket_key,
  station,
  attempt,
}: StationRequested): StationJobRequest {
  if (!WorkerJob.UUID_PATTERN.test(run_id))
    throw new BadRequestError(`Run id '${run_id}' is not a UUID`);

  const run: StationJobRequest = {
    runId: run_id.toLowerCase(),
    ticket: ticket_key,
    station,
    attempt,
  };

  return run;
}

// NOTE: apart from normalizedRun, since the Job name is made of that run and must not change.
function normalizedTicketId({ ticket_id }: StationRequested): string {
  if (!WorkerJob.UUID_PATTERN.test(ticket_id))
    throw new BadRequestError(`Ticket id '${ticket_id}' is not a UUID`);

  const ticketId: string = ticket_id.toLowerCase();

  return ticketId;
}

// NOTE: both ids are checked UUIDs, so they are valid label values; ticket and station may not be.
function runLabels(
  labels: LabelKeys,
  { runId }: StationJobRequest,
  ticketId: string,
): Record<string, string> {
  const ids: Record<string, string> = { [labels.RUN_ID]: runId, [labels.TICKET_ID]: ticketId };

  return ids;
}

// NOTE: an existing Job of the same run counts as created, so a redelivered message starts no second worker.
export class JobCreator {
  constructor(
    private readonly jobs: Pick<JobsRepository, 'buildWorkerJob' | 'create' | 'get' | 'labels'>,
    private readonly config: JobCreatorConfig,
  ) {}

  // NOTE: the run reaches the worker through the template's placeholders, not env: the agent's
  // template has no 'worker' container to put env on. Station and attempt are only in the name.
  async createForStation(message: StationRequested): Promise<StationJobResult> {
    const run: StationJobRequest = normalizedRun(message);
    const ticketId: string = normalizedTicketId(message);
    const name: string = jobName(run);
    const template: TemplateValues = templateValuesFor(message, this.config.defaultModel());
    const labels: Record<string, string> = runLabels(this.jobs.labels, run, ticketId);
    const job: V1Job = this.jobs.buildWorkerJob({
      name,
      template,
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
