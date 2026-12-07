import pino, { Logger } from 'pino';
import { env } from './env';

const logger: Logger = pino({
  level: env.LOG_LEVEL,
  timestamp: pino.stdTimeFunctions.isoTime,
  name: env.APP_NAME,
  formatters: {
    level: (label: string, number: number): object => {
      return { severity: label, level: number };
    },
  },
  redact: {
    // Paths correspond to where koa-pino-logger middleware outputs these fields [src/middlewares/koa-pino-logger.ts]
    paths: ['request.headers.authorization', 'request.headers.cookie'],
    censor: '******',
  },
});

export { logger };
