import { InputValidationError } from 'openapi-validator-middleware';
import HttpStatusCodes, { getReasonPhrase } from 'http-status-codes';
import { Context, Middleware, Next } from 'koa';
import { toAppError } from '../integrations/k8s/k8s.errors';
import { AppError } from '../helpers/errors';
import { logger } from '../helpers/logger';

const SERVER_ERROR_TEXT: string = getReasonPhrase(HttpStatusCodes.INTERNAL_SERVER_ERROR);

// Read an HTTP status off an unknown throw without an unsafe cast.
function statusOf(err: unknown): number {
  if (err instanceof AppError) return err.statusCode;
  if (typeof err === 'object' && err !== null && 'status' in err) {
    const status: unknown = err.status;
    if (typeof status === 'number') return status;
  }
  return HttpStatusCodes.INTERNAL_SERVER_ERROR;
}

// Serialize a caught error onto the response. Client-safe body only — never the stack/detail.
function respondWithError(ctx: Context, caught: unknown): void {
  const err: unknown = toAppError(caught) ?? caught;

  if (err instanceof InputValidationError) {
    const { errors } = err;
    ctx.status = HttpStatusCodes.BAD_REQUEST;
    ctx.body = { description: Array.isArray(errors) ? JSON.stringify(errors) : errors };
    return;
  }

  const responseStatus: number = statusOf(err);
  const isServerError: boolean = responseStatus >= HttpStatusCodes.INTERNAL_SERVER_ERROR;
  const clientMessage: string = err instanceof Error ? err.message : String(err);

  ctx.status = responseStatus;
  // 5xx messages are hidden behind a generic text so internals never leak.
  ctx.body = { description: isServerError ? SERVER_ERROR_TEXT : clientMessage };

  // Log full internal detail for 5xx only. pino's default `err` serializer expands the
  // error into type/message/stack plus our own `statusCode`/`detail` fields.
  if (isServerError) logger.error({ err, context: ctx.context }, SERVER_ERROR_TEXT);
}

export function errorHandler(): Middleware {
  return async function (ctx: Context, next: Next): Promise<void> {
    try {
      await next();

      const { status, body } = ctx;

      // The target endpoint was not found...
      if (status === HttpStatusCodes.NOT_FOUND && (body === undefined || body === null))
        ctx.throw(
          status,
          new Error(`The requested endpoint '${ctx.method} ${ctx.path}' does not exist`),
        );
    } catch (err) {
      respondWithError(ctx, err);
    }
  };
}
