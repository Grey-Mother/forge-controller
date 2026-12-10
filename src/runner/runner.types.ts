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
}
