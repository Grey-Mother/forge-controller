import { BatchV1Api, CoreV1Api, KubeConfig } from '@kubernetes/client-node';
import { logger } from '../../helpers/logger';
import { env } from '../../helpers/env';

class _K8sClient {
  private batchApi?: BatchV1Api;
  private coreApi?: CoreV1Api;
  readonly shutdownPriority: number = 5;

  // In the cluster: the pod's service account. Locally: ~/.kube/config (or $KUBECONFIG), current context.
  init(): void {
    if (this.batchApi && this.coreApi) return;

    const kubeConfig: KubeConfig = new KubeConfig();

    if (env.K8S_IN_CLUSTER) kubeConfig.loadFromCluster();
    else kubeConfig.loadFromDefault();

    this.batchApi = kubeConfig.makeApiClient(BatchV1Api);
    this.coreApi = kubeConfig.makeApiClient(CoreV1Api);

    logger.info(
      { context: kubeConfig.getCurrentContext(), namespace: env.K8S_NAMESPACE },
      'Kubernetes client initialized',
    );
  }

  getBatchApi(): BatchV1Api {
    if (!this.batchApi) throw new Error('Kubernetes client is not initialized');

    return this.batchApi;
  }

  getCoreApi(): CoreV1Api {
    if (!this.coreApi) throw new Error('Kubernetes client is not initialized');

    return this.coreApi;
  }

  // Cheapest call the controller's Role allows: list one pod in its own namespace.
  async health(): Promise<boolean> {
    try {
      await this.getCoreApi().listNamespacedPod({ namespace: env.K8S_NAMESPACE, limit: 1 });

      return true;
    } catch (err) {
      logger.error({ err }, 'Kubernetes health check failed');

      return false;
    }
  }

  // The client holds no long-lived connections; nothing to drain.
  close(): void {
    logger.info('Closing Kubernetes client...');
  }
}

const K8sClient: _K8sClient = new _K8sClient();

export { K8sClient };
