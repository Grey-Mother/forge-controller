import { koaMiddleware as metrics } from 'prometheus-api-metrics';
import { koaPinoLogger } from './middlewares/koa-pino-logger';
import { healthRouter } from './servers/health/health.routes';
import { k8sRouter, K8sRouterDeps } from './servers/k8s/k8s.routes';
import { errorHandler } from './middlewares/error-handler';
import { contextMiddleware } from './middlewares/context';
import { logger } from './helpers/logger';
import { exit } from './helpers/utils';
import { env } from './helpers/env';
import bodyParser from 'koa-bodyparser';
import Koa from 'koa';

/*
  Both events mean an error escaped every handler in the app. Neither exits by default: a stray
  rejection (e.g. a kafkajs heartbeat mid-rebalance) leaves the rest of the process intact, and
  taking the whole service down for one is worse than logging it. The tradeoff is uncaughtException
  — a throw can unwind out of the middle of a library's synchronous state transition, leaving a
  long-lived client in a state its author never planned for, so a service that would rather restart
  on clean state than serve from a suspect one should set EXIT_ON_PROCESS_ERROR=true. Either way the
  log is at fatal, so alert on it.
 */
['unhandledRejection', 'uncaughtException'].forEach((event: string): void => {
  process.on(event, (err: unknown): void => {
    if (!env.EXIT_ON_PROCESS_ERROR) {
      logger.fatal({ err }, `${event} detected; staying alive...`);

      return;
    }

    logger.fatal({ err }, `${event} detected; exiting...`);

    exit(1);
  });
});

async function createApplication(k8s?: K8sRouterDeps): Promise<Koa> {
  logger.info('Starting application...');

  const app = new Koa();

  app.use(koaPinoLogger());
  app.use(errorHandler());
  app.use(metrics());
  app.use(bodyParser());
  app.use(contextMiddleware());

  app.use(healthRouter());

  if (env.ENABLE_DEBUG_ROUTES && !k8s)
    logger.warn('ENABLE_DEBUG_ROUTES=true has no effect with Docker: /v1/k8s is not mounted');

  if (env.ENABLE_DEBUG_ROUTES && k8s) {
    logger.warn('Debug routes are enabled under /v1/k8s');
    app.use(k8sRouter(k8s));
  }

  return app;
}

export { createApplication };
