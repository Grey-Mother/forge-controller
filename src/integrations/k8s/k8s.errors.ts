import { ApiException } from '@kubernetes/client-node';

export function hasStatus(err: unknown, code: number): boolean {
  return err instanceof ApiException && err.code === code;
}
