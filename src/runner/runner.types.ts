import type { TicketCheck } from './ticket-check';
import type { JobCreator } from './job-creator';
import type { CapacityGate } from './capacity';

// NOTE: the same run always maps to the same Job name.
export interface StationJobRequest {
  // NOTE: the message's run_id, so the Job can be traced back to its run.
  runId: string;
  ticket: string;
  station: string;
  attempt: number;
}

export interface StationJobResult {
  name: string;
  created: boolean;
}

export interface JobCreatorConfig {
  ttlSecondsAfterFinished: number;
  // NOTE: a pod that never starts (bad image, missing Secret) fails after this instead of holding a slot.
  activeDeadlineSeconds: number;
  // NOTE: the model for a run, since a station request names none: the template's default, read per Job.
  defaultModel: () => string;
}

export interface StationFlowDeps {
  ticketCheck: Pick<TicketCheck, 'waitForTicket'>;
  capacity: Pick<CapacityGate, 'waitForCapacity'>;
  jobCreator: Pick<JobCreator, 'createForStation'>;
}

export interface StationJobLog {
  job: string;
  created: boolean;
  runId: string;
  ticketId: string;
  ticket: string;
  station: string;
  attempt: number;
  requestId: string;
}
