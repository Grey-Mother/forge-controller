import { CoreV1Api, V1Pod } from '@kubernetes/client-node';
import { JOB_NAME_LABEL, selectorFor } from './k8s.labels';
import { hasStatus } from './k8s.errors';
import HttpStatusCodes from 'http-status-codes';

// Read-only on purpose: the controller's Role grants get/list/watch on pods and nothing more.
export class PodsRepository {
  constructor(
    private readonly coreApi: CoreV1Api,
    private readonly namespace: string,
  ) {}

  async get(name: string): Promise<V1Pod | undefined> {
    try {
      return await this.coreApi.readNamespacedPod({ name, namespace: this.namespace });
    } catch (err) {
      if (hasStatus(err, HttpStatusCodes.NOT_FOUND)) return undefined;

      throw err;
    }
  }

  async list(labelSelector?: string): Promise<V1Pod[]> {
    const { items } = await this.coreApi.listNamespacedPod({
      namespace: this.namespace,
      ...(labelSelector && { labelSelector }),
    });

    return items;
  }

  async listForJob(jobName: string): Promise<V1Pod[]> {
    return this.list(selectorFor({ [JOB_NAME_LABEL]: jobName }));
  }
}
