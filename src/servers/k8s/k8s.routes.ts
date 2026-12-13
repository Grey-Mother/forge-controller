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
  defaultModel: () => string;
}

// Debug routes: they bypass the admission loop, so app.ts mounts them only when enabled.
export function k8sRouter({
  jobs,
  pods,
  capacity,
  jobTtlSeconds,
  defaultModel,
}: K8sRouterDeps): Middleware {
  const router = new Router({ prefix: '/v1/k8s' });
  const controller: K8sController = new K8sController(
    jobs,
    pods,
    capacity,
    jobTtlSeconds,
    defaultModel,
  );

  router.get('/jobs', (ctx: Context) => controller.listJobs(ctx));
  router.get('/jobs/:name', (ctx: Context) => controller.getJob(ctx));
  router.get('/jobs/:name/pods', (ctx: Context) => controller.listJobPods(ctx));
  router.post('/jobs', (ctx: Context) => controller.createJob(ctx));
  router.delete('/jobs/:name', (ctx: Context) => controller.deleteJob(ctx));

  // Outside '/jobs/', so it cannot clash with a Job named 'running-count'.
  router.get('/running-count', (ctx: Context) => controller.countRunningJobs(ctx));
  router.get('/capacity', (ctx: Context) => controller.getCapacity(ctx));

  router.get('/pods', (ctx: Context) => controller.listPods(ctx));
  router.get('/pods/:name', (ctx: Context) => controller.getPod(ctx));

  return router.routes() as Middleware;
}
