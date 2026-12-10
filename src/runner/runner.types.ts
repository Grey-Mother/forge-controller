// NOTE: the same run always maps to the same Job name.
export interface StationJobRequest {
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
