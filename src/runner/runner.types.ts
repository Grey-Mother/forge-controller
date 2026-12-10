// The run a station.requested message asks for; the same run always maps to the same Job.
export interface StationJobRequest {
  ticket: string;
  station: string;
  attempt: number;
}

export interface StationJobResult {
  name: string;
  // NOTE: false when the Job already existed, so a redelivered message is a success, not a second worker.
  created: boolean;
}

export interface JobCreatorConfig {
  ttlSecondsAfterFinished: number;
}
