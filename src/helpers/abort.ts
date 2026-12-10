/**
 * Why `signal` was aborted, as an Error. AbortSignal types its reason as `any`: every abort in
 * this codebase passes an Error (often a kafkajs error whose type tells kafkajs what to do next),
 * which is kept as is; anything else is wrapped, so callers always throw an Error.
 */
export function abortReason(signal: AbortSignal): Error {
  const reason: unknown = signal.reason;

  return reason instanceof Error ? reason : new Error(`Aborted: ${String(reason)}`);
}
