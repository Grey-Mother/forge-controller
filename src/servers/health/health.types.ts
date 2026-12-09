export interface HealthResponse {
  status: string;
  // Names of the dependencies that failed their check; empty when healthy.
  dependencies: string[];
}
