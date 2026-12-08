import { setTimeout as sleep } from 'timers/promises';
import { HealthResponse } from './health.types';

export type HealthCheck = () => Promise<boolean>;

// Well under a typical probe timeout, so a stalled dependency reads as DEGRADED, not as a dead pod.
const DEFAULT_CHECK_TIMEOUT_MS: number = 2000;

// A check that throws or outlasts the timeout counts as unhealthy.
async function runCheck(check: HealthCheck, timeoutMs: number): Promise<boolean> {
  const timer: AbortController = new AbortController();

  try {
    return await Promise.race([
      check().catch(() => false),
      sleep(timeoutMs, false, { signal: timer.signal }),
    ]);
  } finally {
    timer.abort();
  }
}

export class HealthService {
  // No checks are wired today: /health only says the process answers. Kept for a future dependency
  // that is cheap to probe; Kubernetes is checked once at startup instead (K8sClient.verifyAccess).
  constructor(
    private readonly checks: Record<string, HealthCheck> = {},
    private readonly timeoutMs: number = DEFAULT_CHECK_TIMEOUT_MS,
  ) {}

  // Always answers: a dependency outage shows as DEGRADED with its name, not as a failed probe.
  async getHealth(): Promise<HealthResponse> {
    const results: [string, boolean][] = await Promise.all(
      Object.entries(this.checks).map(async ([name, check]): Promise<[string, boolean]> => [
        name,
        await runCheck(check, this.timeoutMs),
      ]),
    );
    const unhealthy: string[] = results.filter(([, healthy]) => !healthy).map(([name]) => name);

    return { status: unhealthy.length ? 'DEGRADED' : 'OK', dependencies: unhealthy };
  }
}
