// NOTE: the Kubernetes client sets no request timeout; a hung API server would stall the caller unlogged.
export async function withTimeout<T>(work: Promise<T>, timeoutMs: number): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const deadline: Promise<never> = new Promise<never>((_resolve, reject) => {
    const error: Error = new Error(`No answer within ${timeoutMs}ms`);

    timer = setTimeout(() => reject(error), timeoutMs);
  });

  try {
    const result: T = await Promise.race([work, deadline]);

    return result;
  } finally {
    clearTimeout(timer);
  }
}
