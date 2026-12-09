import { ApiException } from '@kubernetes/client-node';
import { toAppError } from '../../src/integrations/k8s/k8s.errors';
import { BadRequestError } from '../../src/helpers/errors';

function apiError(code: number, body: unknown): ApiException<unknown> {
  return new ApiException(code, `HTTP ${code}`, body, {});
}

describe('toAppError', function () {
  it('should turn a 422 into a 400 carrying the API server message', function () {
    const body = JSON.stringify({ kind: 'Status', message: 'Job.batch "x" is invalid' });
    const mapped = toAppError(apiError(422, body));

    expect(mapped).toBeInstanceOf(BadRequestError);
    expect(mapped?.message).toBe('Job.batch "x" is invalid');
  });

  it('should turn a 400 with a non-JSON body into a generic 400', function () {
    const mapped = toAppError(apiError(400, 'unable to parse requirement'));

    expect(mapped).toBeInstanceOf(BadRequestError);
    expect(mapped?.message).toBe('Kubernetes rejected the request');
  });

  it('should leave a 403 alone so it is answered with 500', function () {
    expect(toAppError(apiError(403, '{}'))).toBeUndefined();
  });

  it('should leave errors that are not from the API server alone', function () {
    expect(toAppError(new Error('ECONNREFUSED'))).toBeUndefined();
  });
});
