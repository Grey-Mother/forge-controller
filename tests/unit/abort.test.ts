import { abortReason } from '../../src/helpers/abort';

describe('abortReason', function () {
  it('should return an Error reason as is', function () {
    const reason = new Error('shutting down');
    const controller = new AbortController();
    controller.abort(reason);

    expect(abortReason(controller.signal)).toBe(reason);
  });

  it('should wrap a reason that is not an Error', function () {
    const controller = new AbortController();
    controller.abort('stop');

    const reason = abortReason(controller.signal);

    expect(reason).toBeInstanceOf(Error);
    expect(reason.message).toBe('Aborted: stop');
  });
});
