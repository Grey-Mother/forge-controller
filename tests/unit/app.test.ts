import { K8sRouterDeps } from '../../src/servers/k8s/k8s.routes';
import { createServer, Server } from 'http';
import { AddressInfo } from 'net';
import { vi } from 'vitest';
import axios from 'axios';
import Koa from 'koa';

const { env, logger } = vi.hoisted(() => ({
  env: { ENABLE_DEBUG_ROUTES: true },
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

vi.mock('../../src/helpers/env', () => ({ env }));
vi.mock('../../src/helpers/logger', () => ({ logger }));
vi.mock('../../src/helpers/utils', () => ({ exit: vi.fn() }));
// NOTE: it looks for its parent module when it loads, which vitest does not give it.
vi.mock('prometheus-api-metrics', () => ({
  koaMiddleware: () => (_ctx: unknown, next: () => Promise<void>) => next(),
}));

vi.mock('../../src/middlewares/koa-pino-logger', () => ({
  koaPinoLogger: () => (_ctx: unknown, next: () => Promise<void>) => next(),
}));

describe('The debug routes', function () {
  type AppModule = typeof import('../../src/app');

  const NO_EFFECT: string =
    'ENABLE_DEBUG_ROUTES=true has no effect with Docker: /v1/k8s is not mounted';

  let server: Server;

  async function status(k8s?: K8sRouterDeps): Promise<number> {
    const { createApplication }: AppModule = await vi.importActual('../../src/app');
    const app: Koa = await createApplication(k8s);

    server = createServer((req, res) => void app.callback()(req, res));
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));

    const { port } = server.address() as AddressInfo;
    const response = await axios.get(`http://127.0.0.1:${port}/v1/k8s/running-count`, {
      validateStatus: () => true,
    });

    return response.status;
  }

  beforeEach(function () {
    vi.clearAllMocks();
  });

  afterEach(async function () {
    await new Promise((resolve) => server.close(resolve));
  });

  it('should be mounted with Kubernetes', async function () {
    const k8s = { jobs: { countRunning: async () => 2 } } as unknown as K8sRouterDeps;

    await expect(status(k8s)).resolves.toBe(200);
    expect(logger.warn).not.toHaveBeenCalledWith(NO_EFFECT);
  });

  it('should be missing with Docker, with a warning', async function () {
    await expect(status()).resolves.toBe(404);
    expect(logger.warn).toHaveBeenCalledExactlyOnceWith(NO_EFFECT);
  });
});
