import { setTimeout as sleep } from 'timers/promises';

export type Sleep = (ms: number, signal?: AbortSignal) => Promise<void>;

// Rejects with an AbortError when the signal fires (shutdown, rebalance).
export const defaultSleep: Sleep = async (ms, signal) => {
  await sleep(ms, undefined, { signal });
};
