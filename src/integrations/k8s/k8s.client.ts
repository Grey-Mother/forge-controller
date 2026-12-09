import { BatchV1Api, CoreV1Api, KubeConfig } from '@kubernetes/client-node';
import { setTimeout as sleep } from 'timers/promises';
import { logger } from '../../helpers/logger';
import { env } from '../../helpers/env';

const STARTUP_CHECK_TIMEOUT_MS: number = 10_000;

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

  /**
   * Startup check: the API server is reachable and the controller's Role works in its namespace.
   * Cheapest call the Role allows: list one pod. Throws, so a bad kubeconfig, RBAC or namespace
   * stops the process at startup. Not part of /health: probing it on every call would load the API
   * server and flood the logs during an outage.
   */
  async verifyAccess(timeoutMs: number = STARTUP_CHECK_TIMEOUT_MS): Promise<void> {
    // The client sets no request timeout: an API server that hangs (dropped packets) rather than
    // refuses would stall startup before listen, with nothing logged.
    const timer: AbortController = new AbortController();

    try {
      await Promise.race([
        this.getCoreApi().listNamespacedPod({ namespace: env.K8S_NAMESPACE, limit: 1 }),
        sleep(timeoutMs, undefined, { signal: timer.signal }).then(() => {
          throw new Error(`No answer within ${timeoutMs}ms`);
        }),
      ]);
    } catch (err) {
      throw new Error(`Cannot reach the Kubernetes API in namespace '${env.K8S_NAMESPACE}'`, {
        cause: err,
      });
    } finally {
      timer.abort();
    }
  }

  // The client holds no long-lived connections; nothing to drain.
  close(): void {
    logger.info('Closing Kubernetes client...');
  }
}

const K8sClient: _K8sClient = new _K8sClient();

export { K8sClient };
