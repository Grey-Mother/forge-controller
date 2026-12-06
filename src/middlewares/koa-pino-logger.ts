import { Context, Middleware, Next } from 'koa';
import { Common } from '../helpers/constants';
import { logger } from '../helpers/logger';

const excludedPaths: string[] = ['/health', '/metrics', '/favicon.ico'];

export function koaPinoLogger(): Middleware {
  return async function (ctx: Context, next: Next): Promise<void> {
    const start = new Date();

    await next();

    const dontLog: boolean = excludedPaths.includes(ctx.path);

    if (dontLog) return;

    const { context, query, request, response, _matchedRoute, originalUrl } = ctx;
    const urlPrefix: string = _matchedRoute || originalUrl;
    const url: string = `${urlPrefix}?${request.querystring}`.replace(/\?$/, '');
    const elapsed: string = `${Date.now() - start.getTime()}ms`;
    const log = {
      context,
      request: {
        method: request.method,
        url: url,
        query,
        headers: request.headers,
        body: request.body,
      },
      response: {
        status_code: response.status,
        headers: response.headers,
        body: response.body,
      },
      timestamp: new Date().toISOString(),
      elapsed,
    };

    // Treat 5xx responses as errors
    const logLevel: 'error' | 'info' = response.status >= 500 ? 'error' : 'info';

    logger[logLevel](log, Common.INBOUND_REQUEST);
  };
}
