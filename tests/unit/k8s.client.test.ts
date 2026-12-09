import { K8sClient } from '../../src/integrations/k8s/k8s.client';
import { CoreV1Api } from '@kubernetes/client-node';
import { vi } from 'vitest';

// Both pull in env.ts, which hard-exits when a var is missing (no .env in CI).
vi.mock('../../src/helpers/env', () => ({ env: { K8S_NAMESPACE: 'grey-mother' } }));
vi.mock('../../src/helpers/logger', () => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

describe('K8sClient.verifyAccess', function () {
  const listNamespacedPod = vi.fn();

  beforeEach(function () {
    listNamespacedPod.mockReset();
    vi.spyOn(K8sClient, 'getCoreApi').mockReturnValue({
      listNamespacedPod,
    } as unknown as CoreV1Api);
  });

  afterEach(function () {
    vi.restoreAllMocks();
  });

  it('should resolve when one pod can be listed in the namespace', async function () {
    listNamespacedPod.mockResolvedValue({ items: [] });

    await expect(K8sClient.verifyAccess()).resolves.toBeUndefined();
    expect(listNamespacedPod).toHaveBeenCalledWith({ namespace: 'grey-mother', limit: 1 });
  });

  it('should throw with the namespace and the API error as cause', async function () {
    const forbidden = new Error('pods is forbidden');
    listNamespacedPod.mockRejectedValue(forbidden);

    const err: unknown = await K8sClient.verifyAccess().catch((e: unknown) => e);

    expect(err).toBeInstanceOf(Error);
    expect((err as Error).message).toBe(
      "Cannot reach the Kubernetes API in namespace 'grey-mother'",
    );
    expect((err as Error).cause).toBe(forbidden);
  });

  it('should throw when the API server does not answer in time', async function () {
    listNamespacedPod.mockReturnValue(new Promise(() => {}));

    const err: unknown = await K8sClient.verifyAccess(10).catch((e: unknown) => e);

    expect((err as Error).message).toBe(
      "Cannot reach the Kubernetes API in namespace 'grey-mother'",
    );
    expect(((err as Error).cause as Error).message).toBe('No answer within 10ms');
  });
});
