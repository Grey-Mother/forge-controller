import { loadYaml, V1Job } from '@kubernetes/client-node';
import { readFileSync } from 'fs';

/**
 * Reads the worker Job template: a batch/v1 Job manifest, mounted from a ConfigMap in the cluster
 * (K8S_JOB_TEMPLATE_PATH). It is the base of every worker Job; JobsRepository.buildWorkerJob
 * overrides the per-run and safety fields on top. Read once at startup, so a bad template stops
 * the process instead of failing the first run.
 */
export function loadJobTemplate(path: string): V1Job {
  let template: V1Job;

  try {
    template = loadYaml<V1Job>(readFileSync(path, 'utf8'));
  } catch (err) {
    throw new Error(`Cannot read the worker Job template at '${path}'`, { cause: err });
  }

  if (template?.apiVersion !== 'batch/v1' || template.kind !== 'Job')
    throw new Error(`The worker Job template at '${path}' must be a batch/v1 Job`);

  if (!template.spec?.template?.spec)
    throw new Error(`The worker Job template at '${path}' has no spec.template.spec`);

  return template;
}
