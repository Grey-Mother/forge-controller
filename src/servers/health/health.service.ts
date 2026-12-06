import { HealthResponse } from './health.types';

export type HealthCheck = () => Promise<boolean>;

export class HealthService {
  constructor(private readonly checks: Record<string, HealthCheck> = {}) {}

  // Always answers: a dependency outage shows as DEGRADED with its name, not as a failed probe.
  async getHealth(): Promise<HealthResponse> {
    const results: [string, boolean][] = await Promise.all(
      Object.entries(this.checks).map(async ([name, check]): Promise<[string, boolean]> => [
        name,
        await check(),
      ]),
    );
    const unhealthy: string[] = results.filter(([, healthy]) => !healthy).map(([name]) => name);

    return { status: unhealthy.length ? 'DEGRADED' : 'OK', dependencies: unhealthy };
  }
}
