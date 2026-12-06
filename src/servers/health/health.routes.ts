import { HealthController } from './health.controller';
import { Context, Middleware } from 'koa';
import Router from '@koa/router';

export function healthRouter(): Middleware {
  const router = new Router();
  const healthController: HealthController = new HealthController();

  router.get('/health', (ctx: Context): Promise<void> => healthController.getHealth(ctx));

  return router.routes() as Middleware;
}
