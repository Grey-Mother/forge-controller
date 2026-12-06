import { ExtendableContext, Middleware, Next } from 'koa';
import { Common, Headers } from '../helpers/constants';
import { randomUUID } from 'node:crypto';

export interface RequestContext {
  [Headers.X_LUDEO_REQUEST_ID]?: string;
  [Headers.IDEMPOTENCY_KEY]?: string;
  [Headers.X_LUDEO_USER_ID]?: string;
}

declare module 'koa' {
  interface ExtendableContext {
    context: RequestContext;
  }
}

export function contextMiddleware(): Middleware {
  return async (ctx: ExtendableContext, next: Next): Promise<void> => {
    // Guarantee a correlation id: use the caller's header, else mint one so every request is
    // traceable end-to-end. Echo it back so the caller can correlate too.
    const requestId: string = ctx.get(Headers.X_LUDEO_REQUEST_ID) || randomUUID();
    ctx.set(Headers.X_LUDEO_REQUEST_ID, requestId);

    // Keep only the headers that were actually present (ctx.get returns '' when absent).
    const idempotencyKey: string = ctx.get(Headers.IDEMPOTENCY_KEY);
    const userId: string = ctx.get(Headers.X_LUDEO_USER_ID);

    ctx.context = {
      [Headers.X_LUDEO_REQUEST_ID]: requestId,
      ...(idempotencyKey !== Common.EMPTY_STRING && { [Headers.IDEMPOTENCY_KEY]: idempotencyKey }),
      ...(userId !== Common.EMPTY_STRING && { [Headers.X_LUDEO_USER_ID]: userId }),
    };

    await next();
  };
}
