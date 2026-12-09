import { logger } from '../helpers/logger';

export type Heartbeat = () => Promise<void> | void;

export const DEFAULT_HEARTBEAT_INTERVAL_MS = 1000;

/*
  Runs heartbeat (e.g. the Kafka payload.heartbeat()) every intervalMs until the returned stop is
  called, so a consumer holding a message stays in its group for the whole wait. It runs on its own
  timer, not once per retry: retry_interval (15s) is longer than the Kafka session timeout (9s), and
  a failed check or a slow request must heartbeat too.
 */
export function startHeartbeat(
  heartbeat: Heartbeat | undefined,
  intervalMs: number,
  waitingOn: string,
): () => void {
  if (!heartbeat) return () => {};

  const timer: NodeJS.Timeout = setInterval(() => void beat(heartbeat, waitingOn), intervalMs);

  return () => clearInterval(timer);
}

// A heartbeat rejects routinely (e.g. mid-rebalance) and kafkajs recovers on its own: warn, don't throw.
async function beat(heartbeat: Heartbeat, waitingOn: string): Promise<void> {
  try {
    await heartbeat();
  } catch (err) {
    logger.warn({ err }, `Heartbeat while waiting for ${waitingOn} failed`);
  }
}
