import { HealthService } from '../../src/servers/health/health.service';
import { HealthController } from '../../src/servers/health/health.controller';
import HttpStatusCodes from 'http-status-codes';
import { Context } from 'koa';

describe('When sending request to GET /health', function () {
  let healthController: HealthController;
  let ctx: Context;

  beforeAll(async () => {
    healthController = new HealthController();
  });

  beforeEach(async () => {
    ctx = {} as Context;
  });

  it('should return 200 OK', async function () {
    await healthController.getHealth(ctx);

    expect(ctx).toMatchObject({
      status: HttpStatusCodes.OK,
      body: {
        status: 'OK',
        dependencies: [],
      },
    });
  });
});

describe('When a dependency check fails', function () {
  it('should report DEGRADED with the failing dependency', async function () {
    const service = new HealthService({
      k8s: async () => false,
      other: async () => true,
    });

    await expect(service.getHealth()).resolves.toEqual({
      status: 'DEGRADED',
      dependencies: ['k8s'],
    });
  });

  it('should report a check that outlasts the timeout as unhealthy', async function () {
    const service = new HealthService(
      { k8s: () => new Promise<boolean>(() => undefined), other: async () => true },
      10,
    );

    await expect(service.getHealth()).resolves.toEqual({
      status: 'DEGRADED',
      dependencies: ['k8s'],
    });
  });

  it('should report a check that throws as unhealthy', async function () {
    const service = new HealthService({ k8s: () => Promise.reject(new Error('boom')) });

    await expect(service.getHealth()).resolves.toEqual({
      status: 'DEGRADED',
      dependencies: ['k8s'],
    });
  });
});
