// NOTE: what a forge-api request reads, named in its no-answer log.
export type Lookup = 'ticket' | 'budget' | 'controller runs' | 'run report';

// NOTE: why forge-api gave no answer, as logged.
export interface NoAnswer {
  code?: string;
  message?: string;
}

// NOTE: forge-api's `Budget` (GM-035): the controller reads only `allowed`.
export interface Budget {
  allowed: boolean;
}

// NOTE: an entry of the ticket's `runs`: the controller reads only these two fields.
export interface Run {
  id: string;
  status: string;
}

// NOTE: the log level of an answer forge-api gave but the controller cannot use.
export type FailureLevel = 'warn' | 'error';

// NOTE: forge-api's answer to a poll; each requested entry is validated on its own, by the poller.
export interface ControllerRuns {
  requested: unknown[];
  ended: string[];
}

export interface FailedRunReport {
  ticketId: string;
  runId: string;
  reason: string;
}

// NOTE: the body of forge-api's `reportRun`, as far as the controller sends it.
export interface RunReportBody {
  status: 'failed';
  error: string;
}
