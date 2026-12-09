import { ApiException, CoreV1Api } from '@kubernetes/client-node';
import { PodsRepository } from '../../src/integrations/k8s/k8s.pods';
import { vi } from 'vitest';

describe('PodsRepository', function () {
  const api = { readNamespacedPod: vi.fn(), listNamespacedPod: vi.fn() };
  const pods = new PodsRepository(api as unknown as CoreV1Api, 'grey-mother');

  beforeEach(function () {
    vi.resetAllMocks();
  });

  it('should list a Job pods by the job-name label Kubernetes sets', async function () {
    api.listNamespacedPod.mockResolvedValue({ items: [] });

    await pods.listForJob('fac-123-build-2');

    expect(api.listNamespacedPod).toHaveBeenCalledWith({
      namespace: 'grey-mother',
      labelSelector: 'batch.kubernetes.io/job-name=fac-123-build-2',
    });
  });

  it('should list without a selector when none is given', async function () {
    api.listNamespacedPod.mockResolvedValue({ items: [] });

    await pods.list();

    expect(api.listNamespacedPod).toHaveBeenCalledWith({ namespace: 'grey-mother' });
  });

  it('should return undefined for a missing pod', async function () {
    api.readNamespacedPod.mockRejectedValue(new ApiException(404, 'not found', '', {}));

    await expect(pods.get('missing')).resolves.toBeUndefined();
  });
});
