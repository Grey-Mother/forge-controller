import { HealthCheck, HealthService } from './health.service';
import { HealthController } from './health.controller';
import { Context, Middleware } from 'koa';
import Router from '@koa/router';

export function healthRouter(checks: Record<string, HealthCheck> = {}): Middleware {
  const router = new Router();
  const healthController: HealthController = new HealthController(new HealthService(checks));

  router.get('/health', (ctx: Context): Promise<void> => healthController.getHealth(ctx));

  return router.routes() as Middleware;
}
