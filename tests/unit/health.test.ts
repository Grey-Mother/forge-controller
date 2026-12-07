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
