import { JobsRepository } from '../../integrations/k8s/k8s.jobs';
import { PodsRepository } from '../../integrations/k8s/k8s.pods';
import { K8sController } from './k8s.controller';
import { CapacityGate } from '../../runner/capacity';
import { Context, Middleware } from 'koa';
import Router from '@koa/router';

export interface K8sRouterDeps {
  jobs: JobsRepository;
  pods: PodsRepository;
  capacity: CapacityGate;
  jobTtlSeconds: number;
}

// Debug routes: they bypass the admission loop, so app.ts mounts them only when enabled.
export function k8sRouter({ jobs, pods, capacity, jobTtlSeconds }: K8sRouterDeps): Middleware {
  const router = new Router({ prefix: '/v1/k8s' });
  const controller: K8sController = new K8sController(jobs, pods, capacity, jobTtlSeconds);

  router.get('/jobs', (ctx: Context) => controller.listJobs(ctx));
  // Before '/jobs/:name', or 'running-count' would be read as a Job name.
  router.get('/jobs/running-count', (ctx: Context) => controller.countRunningJobs(ctx));
  router.get('/jobs/:name', (ctx: Context) => controller.getJob(ctx));
  router.get('/jobs/:name/pods', (ctx: Context) => controller.listJobPods(ctx));
  router.post('/jobs', (ctx: Context) => controller.createJob(ctx));
  router.delete('/jobs/:name', (ctx: Context) => controller.deleteJob(ctx));

  router.get('/capacity', (ctx: Context) => controller.getCapacity(ctx));

  router.get('/pods', (ctx: Context) => controller.listPods(ctx));
  router.get('/pods/:name', (ctx: Context) => controller.getPod(ctx));

  return router.routes() as Middleware;
}
