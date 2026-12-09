import { HealthService } from './health.service';
import HttpStatusCodes from 'http-status-codes';
import { Context } from 'koa';

export class HealthController {
  constructor(private readonly healthService: HealthService = new HealthService()) {}

  async getHealth(ctx: Context): Promise<void> {
    ctx.body = await this.healthService.getHealth();
    ctx.status = HttpStatusCodes.OK;
  }
}
